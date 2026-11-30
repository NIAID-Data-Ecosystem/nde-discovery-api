import base64
import hashlib
import hmac
import inspect
import json
import logging
import os
import re
import secrets
import time
from urllib.parse import quote, urlencode, urlsplit

import elasticsearch
from biothings.utils import serializer
from biothings.web.auth.authn import BioThingsAuthnMixin
from biothings.web.auth.oauth_mixins import GithubOAuth2Mixin, OrcidOAuth2Mixin
from biothings.web.handlers import BaseAPIHandler, MetadataSourceHandler
from tornado.httpclient import AsyncHTTPClient, HTTPClientError
from tornado.httputil import HTTPHeaders, url_concat
from tornado.web import HTTPError, RequestHandler
from user_data import (IDENTIFIER_FIELD, _activity_update, _now_iso,
                       _oauth_profile_removals, _oauth_profile_updates,
                       _profile_identifier, _seed_user_doc, _user_doc_id,
                       _with_old_profile_settings)
from xsrf import FrontendRequestMixin, cookie_samesite

EMAIL_RECORD_FIELDS = ("email", "primary", "verified", "visibility")


def _allowed_frontend_origins(config):
    origins = []
    frontend_origin = getattr(config, "FRONTEND_ORIGIN", None)
    if frontend_origin:
        origins.append(frontend_origin)
    origins.extend(getattr(config, "FRONTEND_ORIGIN_ALIASES", []) or [])
    return origins


def safe_next_url(handler, default="/"):
    """Validate `next` to prevent open redirects and enforce SOP constraints.

    Allowed values:
    - absolute URL to an allowlisted frontend origin
    - relative path beginning with a single '/'
    """

    raw_next = handler.get_argument("next", default)
    if not raw_next:
        return default

    # Allow relative paths only (not protocol-relative URLs).
    if raw_next.startswith("/") and not raw_next.startswith("//"):
        return raw_next

    try:
        parsed = urlsplit(raw_next)
    except Exception:
        return default

    if parsed.scheme not in ("http", "https"):
        return default

    origin = f"{parsed.scheme}://{parsed.netloc}" if parsed.netloc else ""
    if origin not in _allowed_frontend_origins(handler.biothings.config):
        return default

    path = parsed.path or "/"
    query = f"?{parsed.query}" if parsed.query else ""
    fragment = f"#{parsed.fragment}" if parsed.fragment else ""
    return origin + path + query + fragment


def _format_email_records(records):
    emails = []
    seen = set()
    for record in records or []:
        if isinstance(record, str):
            record = {"email": record}
        if not isinstance(record, dict):
            continue
        email = record.get("email")
        if not email or email in seen:
            continue
        formatted = {
            field: record[field]
            for field in EMAIL_RECORD_FIELDS
            if record.get(field) is not None
        }
        emails.append(formatted)
        seen.add(email)
    return emails


def _primary_email(email_records, fallback=None):
    emails = _format_email_records(email_records)
    for record in emails:
        if record.get("primary"):
            return record["email"]
    if emails:
        return emails[0]["email"]
    return fallback


def set_user_session_cookie(handler, value):
    cookie_domain = getattr(handler.biothings.config, "COOKIE_DOMAIN", None)
    handler.set_secure_cookie(
        "user",
        value,
        domain=cookie_domain,
        path="/",
        secure=True,
        httponly=True,
        samesite=cookie_samesite(handler.biothings.config),
    )


def clear_user_session_cookie(handler):
    cookie_domain = getattr(handler.biothings.config, "COOKIE_DOMAIN", None)
    handler.clear_cookie("user", domain=cookie_domain, path="/")


_REPO_METADATA_DIR = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "repo_metadata"
)
_HEURISTICS_DIR = os.path.join(_REPO_METADATA_DIR, "heuristics")
_INTERNAL_SOURCE_INFO_FIELDS = {"_mongoCollection", "_mongoFilter"}
# Hub sources not listed under /v1/metadata src. No records carry the
# "VEuPath Collections" catalog name; VEuPathDB and the component sites
# that share its Mongo collection list them instead.
_HIDDEN_SOURCES = {"veupath_collections"}
_source_info_cache = None
# Written by scripts/sync_repo_metadata.py from RepoMetaCuration.
_REPO_MATCHER_CATALOGS_PATH = os.path.join(
    _REPO_METADATA_DIR, "_repo_matcher_approved_catalogs.json"
)
_repo_matcher_catalog_ids_cache = None

_SOURCE_STAT_COUNT_OVERRIDES = {
    "empiar": {
        "field": "includedInDataCatalog.name",
        "value": "Electron Microscopy Public Image Archive",
    },
}


def _load_source_info():
    """Load per-repo metadata dicts keyed by source name.

    Curated data lives under ``nde-web/repo_metadata/<key>.json``. Any
    ``nde-web/repo_metadata/heuristics/<key>.json`` cache files (written
    by ``scripts/compute_heuristics.py``) are merged in as fallbacks:
    heuristic values only fill fields the curated JSON did not already
    set, so hand-curated data always wins.

    The disk read is cached for the process lifetime; callers get a
    fresh top-level mapping so per-request mutations don't leak into
    the cache.
    """
    global _source_info_cache
    if _source_info_cache is None:
        result = {}
        if os.path.isdir(_REPO_METADATA_DIR):
            for name in sorted(os.listdir(_REPO_METADATA_DIR)):
                if not name.endswith(".json") or name.startswith("_"):
                    continue
                key = name[:-5]
                with open(
                    os.path.join(_REPO_METADATA_DIR, name), "r"
                ) as f:
                    result[key] = json.load(f)
        # Heuristic fields that track freshness: always prefer the
        # record-level aggregate, since curated sheet values go stale.
        # Per SourceMetaCuration - heuristics.tsv: "pull the most recent
        # dateModified value from those records and assign it".
        _HEURISTIC_OVERRIDES = {"dateModified"}
        if os.path.isdir(_HEURISTICS_DIR):
            for name in sorted(os.listdir(_HEURISTICS_DIR)):
                if not name.endswith(".json") or name.startswith("_"):
                    continue
                key = name[:-5]
                if key not in result:
                    continue
                with open(
                    os.path.join(_HEURISTICS_DIR, name), "r"
                ) as f:
                    heuristic = json.load(f)
                for field, value in heuristic.items():
                    if field in _HEURISTIC_OVERRIDES:
                        result[key][field] = value
                    elif field not in result[key]:
                        result[key][field] = value
        _source_info_cache = result
    return {k: dict(v) for k, v in _source_info_cache.items()}


def _load_repo_matcher_catalog_ids():
    """DDE ResourceCatalog IDs that ODSET approved for the portal's
    Repository Matcher, sorted. Cached for the process lifetime."""
    global _repo_matcher_catalog_ids_cache
    if _repo_matcher_catalog_ids_cache is None:
        catalogs = {}
        if os.path.exists(_REPO_MATCHER_CATALOGS_PATH):
            with open(_REPO_MATCHER_CATALOGS_PATH) as f:
                catalogs = json.load(f)
        _repo_matcher_catalog_ids_cache = sorted(catalogs)
    return list(_repo_matcher_catalog_ids_cache)


class BaseLoginHandler(BaseAPIHandler):
    PROVIDER_KEY = None
    CALLBACK_PATH = None
    STATE_COOKIE_MAX_AGE_DAYS = 1

    def set_cache_header(self, cache_value):
        # Disable cache headers for auth endpoints
        self.set_header("Cache-Control", "private, max-age=0, no-cache")

    def _callback_url(self):
        web_host = self.biothings.config.WEB_HOST.rstrip("/")
        return web_host + self.CALLBACK_PATH

    def _state_cookie_name(self):
        # __Host- pins the cookie to this API host, so staging and prod logins
        # can't overwrite each other's state.
        return f"__Host-oauth_state_{self.PROVIDER_KEY}"

    def _set_oauth_state_cookie(self, state, next_url, **extra):
        self.set_secure_cookie(
            self._state_cookie_name(),
            json.dumps({"state": state, "next": next_url, **extra}),
            expires_days=self.STATE_COOKIE_MAX_AGE_DAYS,
            path="/",
            secure=True,
            httponly=True,
            samesite=cookie_samesite(self.biothings.config),
        )

    def _pop_oauth_state_cookie(self):
        raw = self.get_secure_cookie(
            self._state_cookie_name(),
            max_age_days=self.STATE_COOKIE_MAX_AGE_DAYS,
        )
        self.clear_cookie(self._state_cookie_name(), path="/", secure=True)
        if not raw:
            return None
        try:
            value = json.loads(raw.decode())
        except (AttributeError, TypeError, json.JSONDecodeError):
            return None
        return value if isinstance(value, dict) else None

    def _state_next_url(self, state_cookie):
        next_url = (state_cookie or {}).get("next")
        if isinstance(next_url, str) and next_url:
            return next_url
        # Without the state cookie, send the user back to the portal, not the API.
        frontend_origin = getattr(self.biothings.config, "FRONTEND_ORIGIN", None)
        return f"{frontend_origin.rstrip('/')}/" if frontend_origin else "/"

    def _new_oauth_state(self, **extra):
        """Store a fresh OAuth `state` and the validated `next` URL in a cookie.

        Providers can keep other per-login values, such as a PKCE verifier, in `extra`.
        """
        state = secrets.token_urlsafe(32)
        self._set_oauth_state_cookie(state, safe_next_url(self, "/"), **extra)
        return state

    def _verified_callback_next_url(self, error_code):
        """Check an OAuth callback; return its `next` URL, or None after redirecting.

        A provider error or a `state` mismatch redirects back with `error_code`.
        Either can come from a forged link, so an existing session is kept.
        The state cookie's values stay on `self._callback_state` for the rest
        of the callback.
        """
        state_cookie = self._pop_oauth_state_cookie()
        self._callback_state = state_cookie or {}
        next_url = self._state_next_url(state_cookie)
        provider_error = self.get_argument("error", None)
        returned_state = self.get_argument("state", None)
        expected_state = (state_cookie or {}).get("state")
        state_valid = (
            bool(returned_state)
            and isinstance(expected_state, str)
            and hmac.compare_digest(returned_state.encode(), expected_state.encode())
        )
        if provider_error or not state_valid:
            if provider_error:
                # %r keeps text from a forged link on one log line.
                logging.warning(
                    "%s login returned error %r: %r",
                    self.PROVIDER_KEY,
                    provider_error,
                    self.get_argument("error_description", None),
                )
            else:
                logging.warning("%s OAuth state validation failed", self.PROVIDER_KEY)
            self.redirect(url_concat(next_url, {"login_error": error_code}))
            return None
        return next_url

    def _redirect_with_login_error(self, error_code, next_url="/"):
        clear_user_session_cookie(self)
        self.redirect(url_concat(next_url, {"login_error": error_code}))

    async def _update_user_profile(self, es, doc_id, index, updates, removals=None):
        removals = removals or []
        if not removals:
            await es.update(id=doc_id, body={"doc": updates}, index=index)
            return

        await es.update(
            id=doc_id,
            body={
                "script": {
                    "source": """
                        for (entry in params.updates.entrySet()) {
                            ctx._source[entry.getKey()] = entry.getValue();
                        }
                        for (field in params.removals) {
                            ctx._source.remove(field);
                        }
                    """,
                    "params": {
                        "updates": updates,
                        "removals": removals,
                    },
                },
            },
            index=index,
        )

    async def _ensure_user_profile(self, user_dict: dict):
        """Create a user profile document in ES if one does not yet exist.

        Called after every successful OAuth login so the profile is always
        available for the /user/data endpoints.
        """
        es = self.biothings.elasticsearch.async_client
        index = self.biothings.config.ES_USER_INDEX
        doc_id = _user_doc_id(user_dict)
        try:
            resp = await es.get(id=doc_id, index=index)
        except elasticsearch.exceptions.NotFoundError:
            try:
                doc = await self._new_user_profile(es, index, user_dict)
                await es.index(id=doc_id, body=doc, index=index)
                logging.info("Created new user profile %s", doc_id)
            except Exception:
                logging.warning(
                    "Could not create user profile %s", doc_id, exc_info=True
                )
        except Exception:
            # Non-fatal: the profile will be created lazily via GET /user/data
            logging.warning(
                "Could not ensure user profile %s", doc_id, exc_info=True
            )
        else:
            existing = resp.get("_source", {})
            updates = _oauth_profile_updates(existing, user_dict)
            removals = _oauth_profile_removals(existing, user_dict)
            if removals and "updated" not in updates:
                updates["updated"] = _now_iso()
            updates.update(_activity_update())
            if updates:
                try:
                    await self._update_user_profile(
                        es,
                        doc_id,
                        index,
                        updates,
                        removals,
                    )
                    logging.info("Updated user profile identity fields %s", doc_id)
                except Exception:
                    logging.warning(
                        "Could not update user profile %s", doc_id, exc_info=True
                    )

    async def _new_user_profile(self, es, index, user_dict):
        """Return the document for a user's first profile."""
        return _seed_user_doc(user_dict)


class OpenIDConnectLoginHandler(BaseLoginHandler):
    """OAuth2 authorization-code login flow for OpenID Connect providers."""

    AUTHORIZE_URL = None
    TOKEN_URL = None
    USERINFO_URL = None
    SCOPES = ["openid", "profile", "email"]
    PROVIDER_NAME = None
    CLIENT_ID_CONFIG = None
    CLIENT_SECRET_CONFIG = None

    def _authorize_url(self):
        return self.AUTHORIZE_URL

    def _token_url(self):
        return self.TOKEN_URL

    def _userinfo_url(self):
        return self.USERINFO_URL

    def _redirect_to_provider(self, client_id):
        state = self._new_oauth_state()
        self.redirect(
            url_concat(
                self._authorize_url(),
                {
                    "client_id": client_id,
                    "redirect_uri": self._callback_url(),
                    "response_type": "code",
                    "scope": " ".join(self.SCOPES),
                    "state": state,
                },
            )
        )

    async def get(self):
        client_id = getattr(self.biothings.config, self.CLIENT_ID_CONFIG)
        client_secret = getattr(self.biothings.config, self.CLIENT_SECRET_CONFIG)
        error_code = f"{self.PROVIDER_KEY}_login_failed"
        unavailable_error_code = f"{self.PROVIDER_KEY}_unavailable"
        code = self.get_argument("code", None)

        if not code and not self.get_argument("error", None):
            logging.info("Redirecting to %s for login", self.PROVIDER_NAME)
            self._redirect_to_provider(client_id)
            return

        next_url = self._verified_callback_next_url(error_code)
        if next_url is None:
            return

        logging.info("%s returned code, exchanging for token", self.PROVIDER_NAME)
        try:
            token = await self.openid_get_oauth2_token(
                client_id=client_id,
                client_secret=client_secret,
                code=code,
                redirect_uri=self._callback_url(),
            )
            access_token = (
                token.get("access_token") if isinstance(token, dict) else None
            )
            if not access_token:
                logging.warning(
                    "%s OAuth token response did not include an access token: %s",
                    self.PROVIDER_NAME,
                    token.get("error")
                    if isinstance(token, dict)
                    else type(token).__name__,
                )
                self._redirect_with_login_error(error_code, next_url)
                return
            user = await self._openid_user_from_token(token)
        except (HTTPClientError, ValueError) as exc:
            status = getattr(exc, "code", None)
            provider_error = (
                unavailable_error_code if status and status >= 500 else error_code
            )
            # An error response is the provider's error JSON, never a token.
            response = getattr(exc, "response", None)
            logging.warning(
                "%s OAuth request failed with %s; redirecting with %s. Response: %r",
                self.PROVIDER_NAME,
                status or type(exc).__name__,
                provider_error,
                response.body[:500] if response is not None and response.body else None,
                exc_info=True,
            )
            self._redirect_with_login_error(provider_error, next_url)
            return

        formatted = self._format_user_record(user)
        logging.info("%s auth response: %s", self.PROVIDER_NAME, formatted)
        if formatted:
            set_user_session_cookie(self, formatted)
            await self._ensure_user_profile(json.loads(formatted))
        else:
            clear_user_session_cookie(self)
        self.redirect(next_url)

    async def openid_get_oauth2_token(
        self,
        *,
        client_id,
        client_secret,
        code,
        redirect_uri,
    ):
        http = AsyncHTTPClient()
        headers = HTTPHeaders()
        headers.add("Accept", "application/json")
        headers.add("Content-Type", "application/x-www-form-urlencoded")
        response = await http.fetch(
            self._token_url(),
            method="POST",
            headers=headers,
            body=urlencode(
                {
                    "client_id": client_id,
                    "client_secret": client_secret,
                    "code": code,
                    "grant_type": "authorization_code",
                    "redirect_uri": redirect_uri,
                }
            ),
        )
        return json.loads(response.body)

    async def _openid_user_from_token(self, token):
        """Return the user's claims for a token response that has an access token."""
        return await self.openid_get_authenticated_user(token["access_token"])

    async def openid_get_authenticated_user(self, access_token):
        http = AsyncHTTPClient()
        headers = HTTPHeaders()
        headers.add("Accept", "application/json")
        headers.add("Authorization", f"Bearer {access_token}")
        response = await http.fetch(
            self._userinfo_url(),
            method="GET",
            headers=headers,
        )
        return json.loads(response.body)


class UserInfoHandler(FrontendRequestMixin, BioThingsAuthnMixin, BaseLoginHandler):
    """Return the authenticated user profile or challenge the client."""

    def get(self):
        if self.current_user:
            self.write(self.current_user)
            return

        header = self.get_www_authenticate_header()
        if header:
            self.clear()
            self.set_header("WWW-Authenticate", header)
            self.set_status(401, "Unauthorized")
            self.finish()
            return

        raise HTTPError(403)


class LogoutHandler(FrontendRequestMixin, BaseLoginHandler):
    """Clear the auth cookie. The portal POSTs here with its XSRF token."""

    CORS_METHODS = "POST, OPTIONS"

    def get(self):
        # Kept for portal builds that still navigate here; remove once every
        # deployed portal logs out with POST.
        clear_user_session_cookie(self)
        self.redirect(safe_next_url(self, "/"))

    def post(self):
        clear_user_session_cookie(self)
        self.set_status(204)
        self.finish()


class GitHubLoginHandler(BaseLoginHandler, GithubOAuth2Mixin):
    """Initiate or complete the GitHub OAuth2 handshake."""

    SCOPES = ["user:email"]
    PROVIDER_KEY = "github"
    CALLBACK_PATH = "/login/github"

    async def get(self):
        client_id = self.biothings.config.GITHUB_CLIENT_ID
        client_secret = self.biothings.config.GITHUB_CLIENT_SECRET
        code = self.get_argument("code", None)

        if not code and not self.get_argument("error", None):
            logging.info("Redirecting to GitHub for login")
            self.authorize_redirect(
                redirect_uri=self._callback_url(),
                client_id=client_id,
                scope=self.SCOPES,
                extra_params={"state": self._new_oauth_state()},
            )
            return

        next_url = self._verified_callback_next_url("github_login_failed")
        if next_url is None:
            return

        logging.info("GitHub returned code, exchanging for token")
        try:
            token = await self.github_get_oauth2_token(
                client_id=client_id,
                client_secret=client_secret,
                code=code,
            )
            access_token = token.get("access_token") if isinstance(token, dict) else None
            if not access_token:
                logging.warning(
                    "GitHub OAuth token response did not include an access token: %s",
                    token.get("error") if isinstance(token, dict) else type(token).__name__,
                )
                self._redirect_with_login_error("github_login_failed", next_url)
                return
            user = await self.github_get_authenticated_user(access_token)
            emails = await self.github_get_authenticated_user_emails(access_token)
        except HTTPClientError as exc:
            error_code = (
                "github_unavailable" if exc.code and exc.code >= 500 else "github_login_failed"
            )
            logging.warning(
                "GitHub OAuth request failed with HTTP %s; redirecting with %s",
                exc.code,
                error_code,
                exc_info=True,
            )
            self._redirect_with_login_error(error_code, next_url)
            return
        formatted = self._format_user_record(user, emails=emails)
        logging.info("GitHub auth response: %s", formatted)
        if formatted:
            set_user_session_cookie(self, formatted)
            await self._ensure_user_profile(json.loads(formatted))
        else:
            clear_user_session_cookie(self)
        self.redirect(next_url)

    async def github_get_authenticated_user_emails(self, access_token):
        """Fetch GitHub account email addresses when the granted scope allows it."""
        http = self.get_auth_http_client()
        headers = HTTPHeaders()
        headers.add("Authorization", f"token {access_token}")
        headers.add("Accept", "application/vnd.github+json")
        try:
            response = await http.fetch(
                self._GITHUB_API_URL_BASE + "user/emails",
                method="GET",
                headers=headers,
            )
        except HTTPClientError:
            logging.info("GitHub email lookup was unavailable", exc_info=True)
            return []
        try:
            emails = json.loads(response.body)
        except (TypeError, json.JSONDecodeError):
            logging.info("GitHub email lookup returned invalid JSON", exc_info=True)
            return []
        return emails if isinstance(emails, list) else []

    @staticmethod
    def _format_user_record(user, emails=None):
        email_records = _format_email_records(emails)
        public_email = user.get("email")
        if public_email:
            email_records = _format_email_records([*email_records, public_email])
        payload = {
            "username": user.get("login"),
            "oauth_provider": "GitHub",
        }
        if not payload["username"]:
            return None
        for field in ["name", "avatar_url", "company"]:
            value = user.get(field)
            if value:
                key = "organization" if field == "company" else field
                payload[key] = value
        email = _primary_email(email_records, public_email)
        if email:
            payload["email"] = email
        if email_records:
            payload["emails"] = email_records
        return json.dumps(payload)


class ORCIDLoginHandler(BaseLoginHandler, OrcidOAuth2Mixin):
    """Initiate or complete the ORCID OAuth2 handshake."""

    SCOPES = ["/authenticate", "openid"]
    PROVIDER_KEY = "orcid"
    CALLBACK_PATH = "/login/orcid"

    async def get(self):
        client_id = self.biothings.config.ORCID_CLIENT_ID
        client_secret = self.biothings.config.ORCID_CLIENT_SECRET
        code = self.get_argument("code", None)

        if not code and not self.get_argument("error", None):
            logging.info("Redirecting to ORCID for login")
            self.authorize_redirect(
                redirect_uri=self._callback_url(),
                client_id=client_id,
                scope=self.SCOPES,
                extra_params={"state": self._new_oauth_state()},
            )
            return

        next_url = self._verified_callback_next_url("orcid_login_failed")
        if next_url is None:
            return

        logging.info("ORCID returned code, exchanging for token")
        try:
            token = await self.orcid_get_oauth2_token(
                client_id=client_id,
                client_secret=client_secret,
                code=code,
            )
            access_token = token.get("access_token") if isinstance(token, dict) else None
            orcid_id = token.get("orcid") if isinstance(token, dict) else None
            if not access_token or not orcid_id:
                logging.warning(
                    "ORCID OAuth token response was incomplete: %s",
                    token.get("error") if isinstance(token, dict) else type(token).__name__,
                )
                self._redirect_with_login_error("orcid_login_failed", next_url)
                return
            user = await self.orcid_get_authenticated_user_record(token, orcid_id)
        except (HTTPClientError, ValueError) as exc:
            status = getattr(exc, "code", None)
            error_code = (
                "orcid_unavailable" if status and status >= 500 else "orcid_login_failed"
            )
            logging.warning(
                "ORCID OAuth request failed with %s; redirecting with %s",
                status or type(exc).__name__,
                error_code,
                exc_info=True,
            )
            self._redirect_with_login_error(error_code, next_url)
            return
        formatted = self._format_user_record(user)
        logging.info("ORCID auth response: %s", formatted)
        if formatted:
            set_user_session_cookie(self, formatted)
            await self._ensure_user_profile(json.loads(formatted))
        else:
            clear_user_session_cookie(self)
        self.redirect(next_url)

    @staticmethod
    def _format_user_record(user):
        identifier = (user.get("orcid-identifier") or {}).get("path")
        if not identifier:
            return None
        payload = {
            "username": identifier,
            "oauth_provider": "ORCID",
        }
        person = user.get("person") or {}
        name = person.get("name") or {}
        given = (name.get("given-names") or {}).get("value")
        family = (name.get("family-name") or {}).get("value")
        if given:
            payload["name"] = given if not family else f"{given} {family}"
        emails = (person.get("emails") or {}).get("email") or []
        email_records = _format_email_records(emails)
        email = _primary_email(email_records)
        if email:
            payload["email"] = email
        if email_records:
            payload["emails"] = email_records
        activities = user.get("activities-summary") or {}
        employments = activities.get("employments") or {}
        employment = employments.get("employment-summary") or []
        if employment:
            org = (employment[0] or {}).get("organization") or {}
            payload["organization"] = org.get("name")
        return json.dumps({k: v for k, v in payload.items() if v})


class GoogleLoginHandler(OpenIDConnectLoginHandler):
    """Initiate or complete the Google OpenID Connect login handshake."""

    AUTHORIZE_URL = "https://accounts.google.com/o/oauth2/v2/auth"
    TOKEN_URL = "https://oauth2.googleapis.com/token"
    USERINFO_URL = "https://openidconnect.googleapis.com/v1/userinfo"
    PROVIDER_NAME = "Google"
    PROVIDER_KEY = "google"
    CLIENT_ID_CONFIG = "GOOGLE_CLIENT_ID"
    CLIENT_SECRET_CONFIG = "GOOGLE_CLIENT_SECRET"
    CALLBACK_PATH = "/login/google"

    @staticmethod
    def _format_user_record(user):
        identifier = user.get("sub")
        if not identifier:
            return None
        payload = {
            "username": identifier,
            "oauth_provider": "Google",
        }
        if user.get("name"):
            payload["name"] = user["name"]
        if user.get("picture"):
            payload["avatar_url"] = user["picture"]

        email_records = []
        email = user.get("email")
        if email:
            email_record = {
                "email": email,
                "primary": True,
            }
            if user.get("email_verified") is not None:
                email_record["verified"] = user["email_verified"]
            email_records = _format_email_records([email_record])
            payload["email"] = email
            payload["emails"] = email_records
        return json.dumps(payload)


class MicrosoftLoginHandler(OpenIDConnectLoginHandler):
    """Initiate or complete the Microsoft OpenID Connect login handshake."""

    USERINFO_URL = "https://graph.microsoft.com/oidc/userinfo"
    PROFILE_URL = "https://graph.microsoft.com/v1.0/me"
    SCOPES = ["openid", "profile", "email", "User.Read"]
    PROVIDER_NAME = "Microsoft"
    PROVIDER_KEY = "microsoft"
    CLIENT_ID_CONFIG = "MICROSOFT_CLIENT_ID"
    CLIENT_SECRET_CONFIG = "MICROSOFT_CLIENT_SECRET"
    CALLBACK_PATH = "/login/microsoft"

    def _tenant(self):
        return getattr(self.biothings.config, "MICROSOFT_TENANT", "common")

    def _authorize_url(self):
        tenant = quote(str(self._tenant()), safe=".-")
        return f"https://login.microsoftonline.com/{tenant}/oauth2/v2.0/authorize"

    def _token_url(self):
        tenant = quote(str(self._tenant()), safe=".-")
        return f"https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token"

    async def _microsoft_get_profile(self, access_token):
        http = AsyncHTTPClient()
        headers = HTTPHeaders()
        headers.add("Accept", "application/json")
        headers.add("Authorization", f"Bearer {access_token}")
        response = await http.fetch(
            self.PROFILE_URL,
            method="GET",
            headers=headers,
        )
        return json.loads(response.body)

    async def openid_get_authenticated_user(self, access_token):
        user = await super().openid_get_authenticated_user(access_token)
        if user.get("name"):
            return user

        try:
            profile = await self._microsoft_get_profile(access_token)
        except (HTTPClientError, ValueError):
            # A missing display name should not prevent an otherwise valid login.
            logging.warning(
                "Could not retrieve the Microsoft Graph user profile",
                exc_info=True,
            )
            return user

        display_name = profile.get("displayName")
        if not display_name:
            display_name = " ".join(
                value
                for value in (profile.get("givenName"), profile.get("surname"))
                if value
            )
        if display_name:
            user["name"] = display_name

        if not user.get("email"):
            email = profile.get("mail") or profile.get("userPrincipalName")
            if email:
                user["email"] = email
        return user

    @staticmethod
    def _format_user_record(user):
        identifier = user.get("sub")
        if not identifier:
            return None
        payload = {
            "username": identifier,
            "oauth_provider": "Microsoft",
        }
        email = user.get("email")
        # The OIDC endpoint can omit name for personal Microsoft accounts.
        # Keep the opaque subject as the stable identity, but never use it as
        # the user-facing label when an email address is available.
        name = user.get("name") or email
        if name:
            payload["name"] = name
        if user.get("picture"):
            payload["avatar_url"] = user["picture"]

        if email:
            email_records = _format_email_records(
                [{"email": email, "primary": True}]
            )
            payload["email"] = email
            payload["emails"] = email_records
        return json.dumps(payload)


def _pkce_challenge(code_verifier):
    """Return the S256 PKCE challenge for `code_verifier` (RFC 7636)."""
    digest = hashlib.sha256(code_verifier.encode()).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode()


def _jwt_claims(token):
    """Decode a JWT's claims without checking its signature."""
    try:
        payload = token.split(".")[1]
        padded = payload + "=" * (-len(payload) % 4)
        claims = json.loads(base64.urlsafe_b64decode(padded))
    except (AttributeError, IndexError, ValueError) as exc:
        raise ValueError("Malformed JWT") from exc
    if not isinstance(claims, dict):
        raise ValueError("Malformed JWT")
    return claims


ORCID_PUBLIC_API_URL = "https://pub.orcid.org/v3.0"
# NIH Login gives users who sign in through ORCID this synthetic address. NIH CIT
# confirmed the format won't change (RITM0706436).
_NIH_ORCID_EMAIL = re.compile(r"(\d{4}-\d{4}-\d{4}-\d{3}[\dX])@nih\.gov", re.IGNORECASE)


def _orcid_id_from_nih_email(email):
    """Return the ORCID iD in an NIH Login <ORCID iD>@nih.gov address, else None."""
    match = _NIH_ORCID_EMAIL.fullmatch(email or "")
    if not match:
        return None
    orcid_id = match.group(1).upper()
    # The last character is an ISO 7064 MOD 11-2 check digit.
    total = 0
    for digit in orcid_id.replace("-", "")[:-1]:
        total = (total + int(digit)) * 2
    check = (12 - total % 11) % 11
    return orcid_id if orcid_id[-1] == ("X" if check == 10 else str(check)) else None


class OktaLoginHandler(OpenIDConnectLoginHandler):
    """Initiate or complete the NIH Login (NIH Okta) OpenID Connect handshake.

    NIH registered the client with PKCE (S256), a nonce and client_secret_basic,
    and asks that every login's ID token be checked.
    """

    PROVIDER_NAME = "NIH Login"
    PROVIDER_KEY = "okta"
    CLIENT_ID_CONFIG = "OKTA_CLIENT_ID"
    CLIENT_SECRET_CONFIG = "OKTA_CLIENT_SECRET"
    CALLBACK_PATH = "/login/okta"

    async def get(self):
        # Only hosts with an NIH Login client secret in their config serve this login.
        if not getattr(self.biothings.config, self.CLIENT_SECRET_CONFIG, None):
            raise HTTPError(404)
        await super().get()

    def _issuer(self):
        return self.biothings.config.OKTA_ISSUER.rstrip("/")

    def _endpoint(self, name):
        # Okta's org authorization server (issuer https://<domain>) serves
        # /oauth2/v1/*; a custom one (issuer .../oauth2/<id>) serves <issuer>/v1/*.
        issuer = self._issuer()
        base = issuer if "/oauth2/" in issuer else f"{issuer}/oauth2"
        return f"{base}/v1/{name}"

    def _authorize_url(self):
        return self._endpoint("authorize")

    def _token_url(self):
        return self._endpoint("token")

    def _userinfo_url(self):
        return self._endpoint("userinfo")

    def _redirect_to_provider(self, client_id):
        code_verifier = secrets.token_urlsafe(64)
        nonce = secrets.token_urlsafe(32)
        state = self._new_oauth_state(code_verifier=code_verifier, nonce=nonce)
        self.redirect(
            url_concat(
                self._authorize_url(),
                {
                    "client_id": client_id,
                    "redirect_uri": self._callback_url(),
                    "response_type": "code",
                    "scope": " ".join(self.SCOPES),
                    "state": state,
                    "nonce": nonce,
                    "code_challenge": _pkce_challenge(code_verifier),
                    "code_challenge_method": "S256",
                },
            )
        )

    async def openid_get_oauth2_token(
        self,
        *,
        client_id,
        client_secret,
        code,
        redirect_uri,
    ):
        http = AsyncHTTPClient()
        headers = HTTPHeaders()
        headers.add("Accept", "application/json")
        headers.add("Content-Type", "application/x-www-form-urlencoded")
        # client_secret_basic: the client authenticates in the Authorization
        # header, not the form body.
        response = await http.fetch(
            self._token_url(),
            method="POST",
            headers=headers,
            auth_username=client_id,
            auth_password=client_secret,
            auth_mode="basic",
            body=urlencode(
                {
                    "code": code,
                    "code_verifier": self._callback_state.get("code_verifier", ""),
                    "grant_type": "authorization_code",
                    "redirect_uri": redirect_uri,
                }
            ),
        )
        return json.loads(response.body)

    async def _openid_user_from_token(self, token):
        claims = self._verified_id_token_claims(token.get("id_token"))
        user = await self.openid_get_authenticated_user(token["access_token"])
        # OIDC Core 5.3.2: userinfo must describe the user the ID token names.
        if user.get("sub") != claims["sub"]:
            raise ValueError("NIH Login userinfo subject does not match the ID token")
        # NIH's `source` claim names the provider it used (ORCiD, Google,
        # Microsoft or NIH), with the same values on staging and production.
        source = claims.get("source") or user.get("source")
        if source:
            user["idp"] = str(source).strip().lower()
        else:
            logging.warning(
                "NIH Login sent no source claim (idp %r)", claims.get("idp")
            )
        orcid_id = _orcid_id_from_nih_email(user.get("email"))
        if orcid_id:
            user[IDENTIFIER_FIELD] = _profile_identifier("orcid", orcid_id=orcid_id)
            await self._use_public_orcid_emails(user, orcid_id)
        else:
            identifier = _profile_identifier(user.get("idp"), user.get("email"))
            if identifier:
                user[IDENTIFIER_FIELD] = identifier
        return user

    async def _new_user_profile(self, es, index, user_dict):
        """Start a first NIH Login profile from the user's old profile, if any.

        A user's old Google, Microsoft or ORCID profile shares the new profile's
        IDENTIFIER_FIELD (see user_data.py), so its saved items and preferences
        carry over. If the lookup fails, the user still gets an empty profile.
        """
        doc = await super()._new_user_profile(es, index, user_dict)
        identifier = user_dict.get(IDENTIFIER_FIELD)
        if not identifier:
            return doc
        try:
            response = await es.search(
                index=index,
                size=10,
                query={"term": {f"{IDENTIFIER_FIELD}.keyword": identifier}},
            )
            old_profiles = [
                (hit["_id"], hit["_source"]) for hit in response["hits"]["hits"]
            ]
            merged = _with_old_profile_settings(doc, old_profiles)
        except Exception:
            logging.warning(
                "Could not copy older profiles' settings into %s",
                _user_doc_id(user_dict),
                exc_info=True,
            )
            return doc
        if old_profiles:
            logging.info(
                "Copied settings from %s into %s",
                ", ".join(merged["linked_accounts"]),
                _user_doc_id(user_dict),
            )
        return merged

    async def _use_public_orcid_emails(self, user, orcid_id):
        """Swap NIH's synthetic ORCID address for the user's public ORCID emails.

        <ORCID iD>@nih.gov isn't a mailbox, though NIH still marks it verified.
        Like our own ORCID login, keep only the emails the user made public.
        """
        user.pop("email", None)
        user.pop("email_verified", None)
        try:
            user["orcid_emails"] = await self._orcid_public_emails(orcid_id)
        except (HTTPClientError, OSError, ValueError):
            # Without the list, a hidden email and an outage look the same, so
            # leave the iD out too: the profile keeps the emails it already has.
            logging.warning(
                "Could not read public ORCID emails for %s", orcid_id, exc_info=True
            )
            return
        user["orcid"] = orcid_id

    async def _orcid_public_emails(self, orcid_id):
        http = AsyncHTTPClient()
        headers = HTTPHeaders()
        headers.add("Accept", "application/json")
        # The lookup is optional, so it shouldn't hold up the login for long.
        response = await http.fetch(
            f"{ORCID_PUBLIC_API_URL}/{orcid_id}/email",
            method="GET",
            headers=headers,
            request_timeout=5,
        )
        body = json.loads(response.body)
        records = body.get("email") if isinstance(body, dict) else None
        return records if isinstance(records, list) else []

    def _verified_id_token_claims(self, id_token):
        """Return the ID token's claims once they're shown to belong to this login.

        The token comes straight from the token endpoint over TLS, which OIDC
        Core 3.1.3.7 accepts in place of checking its signature.
        """
        claims = _jwt_claims(id_token)
        client_id = getattr(self.biothings.config, self.CLIENT_ID_CONFIG)
        audience = claims.get("aud")
        audiences = audience if isinstance(audience, list) else [audience]
        expires_at = claims.get("exp")
        nonce = self._callback_state.get("nonce")
        if claims.get("iss") != self._issuer():
            raise ValueError("ID token issuer does not match OKTA_ISSUER")
        if client_id not in audiences:
            raise ValueError("ID token was issued to another client")
        if not isinstance(expires_at, (int, float)) or expires_at <= time.time():
            raise ValueError("ID token has expired")
        if not isinstance(nonce, str) or not hmac.compare_digest(
            str(claims.get("nonce", "")).encode(), nonce.encode()
        ):
            raise ValueError("ID token nonce does not match this login")
        if not claims.get("sub"):
            raise ValueError("ID token has no subject")
        return claims

    @staticmethod
    def _format_user_record(user):
        identifier = user.get("sub")
        if not identifier:
            return None
        payload = {
            "username": identifier,
            # Lowercased, this is also the profile ID prefix: okta:<sub>.
            "oauth_provider": "Okta",
        }
        if user.get("idp"):
            payload["idp"] = user["idp"]
        if user.get("orcid"):
            payload["orcid"] = user["orcid"]
        if user.get(IDENTIFIER_FIELD):
            payload[IDENTIFIER_FIELD] = user[IDENTIFIER_FIELD]

        if "orcid_emails" in user:
            email_records = _format_email_records(user["orcid_emails"])
        elif user.get("email"):
            email_record = {"email": user["email"], "primary": True}
            if user.get("email_verified") is not None:
                email_record["verified"] = user["email_verified"]
            email_records = _format_email_records([email_record])
        else:
            email_records = []
        email = _primary_email(email_records)

        full_name = " ".join(
            value
            for value in (user.get("given_name"), user.get("family_name"))
            if value
        )
        name = user.get("name") or full_name or email
        if name:
            payload["name"] = name

        if email:
            payload["email"] = email
            payload["emails"] = email_records
        return json.dumps(payload)


class WebAppHandler(RequestHandler):
    def get(self):
        index_file = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "dist", "index.html"
        )
        if os.path.exists(index_file):
            self.render("dist/index.html")
            return

        logging.info("Unable to find dist folder from react app.")
        raise HTTPError(404)


# Plain /v1/metadata responses as JSON bytes, {biothing_type: (expires_at,
# body)}. The portal fetches this ~2.9 MB document on page loads, and
# building it queries Elasticsearch and reads a file per source.
_metadata_json_cache = {}


class NDESourceHandler(MetadataSourceHandler):
    """
    GET /v1/metadata
    """

    async def get(self):
        # dev=true adds the server's package inventory and index name to the
        # response, so hosts have to opt in with ALLOW_METADATA_DEV.
        if not getattr(self.biothings.config, "ALLOW_METADATA_DEV", False):
            self.args.dev = False
        if self.args.dev or self.args.raw or self.format != "json":
            await super().get()
            return

        body = await self._metadata_json()
        # body is already JSON, so skip BaseAPIHandler.write(), which would
        # serialize it again.
        self.set_header("Content-Type", "application/json; charset=UTF-8")
        RequestHandler.write(self, body)
        self.finish()

    async def _metadata_json(self):
        """The plain /v1/metadata body, rebuilt at most once per
        METADATA_CACHE_TTL_S in each worker."""
        cached = _metadata_json_cache.get(self.biothing_type)
        if cached and time.monotonic() < cached[0]:
            return cached[1]

        # MetadataSourceHandler.get() without dev or raw.
        await self.metadata.refresh(self.biothing_type)
        meta = {
            key: value
            for key, value in self.metadata.get_metadata(self.biothing_type).items()
            if not key.startswith("_")
        }
        meta = self.extras(meta)
        if inspect.isawaitable(meta):
            meta = await meta
        body = serializer.to_json(dict(sorted(meta.items())), return_bytes=True)

        ttl = float(getattr(self.biothings.config, "METADATA_CACHE_TTL_S", 300))
        if ttl > 0:
            _metadata_json_cache[self.biothing_type] = (time.monotonic() + ttl, body)
        return body

    def load_from_cache(self, datasource):
        file_name = f"cache_{datasource}.json"
        folder = "metadata_completeness"
        cache_file = os.path.join(folder, file_name)
        if os.path.exists(cache_file):
            with open(cache_file, "r") as f:
                averages = json.load(f)
            return averages
        return None

    def calculate_metadata_compatibility_average(self, datasource):
        cached_averages = self.load_from_cache(datasource)
        if cached_averages is not None:
            return cached_averages

    async def _refresh_source_stat_count(self, source, config, _meta):
        if source not in _meta["src"]:
            return

        index = getattr(self.metadata, "indices", {}).get(self.biothing_type)
        if not index:
            return

        stats_key = config.get("stats_key", source)
        try:
            response = await self.biothings.elasticsearch.async_client.count(
                index=index,
                query={"term": {config["field"]: config["value"]}},
            )
        except Exception:
            logging.warning(
                "Unable to refresh metadata stats count for source %s",
                source,
                exc_info=True,
            )
            return

        _meta["src"][source].setdefault("stats", {})[stats_key] = response["count"]

    async def extras(self, _meta):
        source_info = _load_source_info()
        for source, data in source_info.items():
            public_data = {
                field: value
                for field, value in data.items()
                if field not in _INTERNAL_SOURCE_INFO_FIELDS
            }
            if source in _meta["src"]:
                _meta["src"][source]["sourceInfo"] = public_data
                _meta["src"][source]["sourceInfo"]["metadata_completeness"] = (
                    self.calculate_metadata_compatibility_average(source)
                )
            elif "parentCollection" in data:
                _meta["src"][source] = {"sourceInfo": public_data}
                # Subset sources share another source's Mongo collection and
                # ES documents (e.g. plasmodb -> veupath_collections, the
                # DSMZ/BacDive culture collections -> bacdive). Borrow the
                # parent's version from that shared source
                parent_key = data.get("_mongoCollection")
                if isinstance(parent_key, list):
                    parent_key = parent_key[0] if parent_key else None
                parent = _meta["src"].get(parent_key)
                if parent and "version" in parent:
                    _meta["src"][source]["version"] = parent["version"]

        # Hide sources only after subset sources borrow their version.
        _meta["src"] = {
            source: info
            for source, info in _meta["src"].items()
            if source not in _HIDDEN_SOURCES
        }

        for source, config in _SOURCE_STAT_COUNT_OVERRIDES.items():
            await self._refresh_source_stat_count(source, config, _meta)

        # Some approved repositories are not harvested sources, so the
        # portal lists them only as DDE ResourceCatalog records, which
        # sourceInfo._RepoMatcherApproved can't reach. Underscore keys survive
        # because index metadata is filtered before extras runs.
        _meta["_RepoMatcherApprovedCatalogIds"] = _load_repo_matcher_catalog_ids()

        return _meta
