"""Async client for the NDE Discovery API, with small in-process caches."""

from __future__ import annotations

import os
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qs, urlparse

import anyio
import httpx2

from nde_mcp import __version__

DEFAULT_API_URL = "https://api.data.niaid.nih.gov/v1"
DEFAULT_PORTAL_URL = "https://data.niaid.nih.gov"
USER_AGENT = f"nde-mcp/{__version__} (+https://github.com/NIAID-Data-Ecosystem/nde-discovery-api)"


@dataclass(frozen=True)
class Settings:
    """The server talks only to the production API and portal. The URLs are fields so the
    tests can point them at a fake API; there is deliberately no setting to change them."""

    api_url: str = DEFAULT_API_URL
    portal_url: str = DEFAULT_PORTAL_URL
    timeout_s: float = 45.0
    cache_ttl_s: float = 3600.0

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            timeout_s=float(os.environ.get("NDE_API_TIMEOUT", "45")),
            cache_ttl_s=float(os.environ.get("NDE_CACHE_TTL", "3600")),
        )


class NDEAPIError(Exception):
    """An API failure whose message is meant for the model."""

    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


def _error_reason(response: httpx2.Response) -> str:
    """Pull the readable part out of a biothings error body."""
    try:
        body = response.json()
    except ValueError:
        return response.text[:300] or f"HTTP {response.status_code}"
    if not isinstance(body, dict):
        return str(body)[:300]
    parts = [str(body[key]) for key in ("error", "details", "reason") if body.get(key)]
    return " - ".join(parts)[:500] or f"HTTP {response.status_code}"


class NDEClient:
    """Thin wrapper over the public, read-only NDE API."""

    def __init__(self, settings: Settings, transport: httpx2.AsyncBaseTransport | None = None):
        self.settings = settings
        self._transport = transport
        self._http: httpx2.AsyncClient | None = None
        self._cache: dict[str, tuple[float, Any]] = {}
        self._locks: dict[str, anyio.Lock] = {}

    def _client(self) -> httpx2.AsyncClient:
        if self._http is None:
            self._http = httpx2.AsyncClient(
                base_url=self.settings.api_url,
                timeout=self.settings.timeout_s,
                headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
                transport=self._transport,
            )
        return self._http

    async def aclose(self) -> None:
        if self._http is not None:
            await self._http.aclose()
            self._http = None

    async def get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        clean = {k: v for k, v in (params or {}).items() if v is not None and v != ""}
        try:
            response = await self._client().get(path, params=clean)
        except httpx2.TimeoutException as exc:
            raise NDEAPIError(
                "The NDE API did not answer in time. Try a narrower query, or try again shortly."
            ) from exc
        except httpx2.HTTPError as exc:
            raise NDEAPIError(f"Could not reach the NDE API ({type(exc).__name__}).") from exc

        status = response.status_code
        if status == 400:
            raise NDEAPIError(f"The NDE API rejected the request: {_error_reason(response)}", status)
        if status == 404:
            raise NDEAPIError(f"The NDE API has nothing at {path} (HTTP 404).", status)
        if status == 429:
            raise NDEAPIError("The NDE API is rate limiting requests (HTTP 429). Wait a moment and retry.")
        if status >= 500:
            raise NDEAPIError(f"The NDE API failed (HTTP {status}). Try again shortly.")
        if status >= 400:
            raise NDEAPIError(f"The NDE API returned HTTP {status}: {_error_reason(response)}")
        try:
            return response.json()
        except ValueError as exc:
            raise NDEAPIError(
                "The NDE API sent a response that is not valid JSON; it may have been cut off."
            ) from exc

    async def query(self, params: dict[str, Any]) -> dict[str, Any]:
        return await self.get("/query", params)

    async def _cached(self, key: str, loader: Callable[[], Awaitable[Any]]) -> Any:
        entry = self._cache.get(key)
        if entry and entry[0] > time.monotonic():
            return entry[1]
        lock = self._locks.setdefault(key, anyio.Lock())
        async with lock:
            entry = self._cache.get(key)
            if entry and entry[0] > time.monotonic():
                return entry[1]
            value = await loader()
            self._cache[key] = (time.monotonic() + self.settings.cache_ttl_s, value)
            return value

    async def field_mapping(self) -> dict[str, dict[str, Any]]:
        """Every indexed field path and its Elasticsearch type (/v1/metadata/fields, ~80 KB)."""
        return await self._cached("fields", lambda: self.get("/metadata/fields"))

    async def source_info(self) -> dict[str, Any]:
        """A condensed copy of /v1/metadata, which is ~3 MB in full."""

        async def load() -> dict[str, Any]:
            return condense_source_metadata(await self.get("/metadata"))

        return await self._cached("sources", load)

    async def repository_counts(self) -> dict[str, Any]:
        """Public record counts per repository name, from the catalog facet."""
        return await self._cached(
            "repository_counts",
            lambda: self.query(
                {
                    "q": "__all__",
                    "size": 0,
                    "facets": "includedInDataCatalog.name",
                    "facet_size": 500,
                }
            ),
        )


def _catalog_record_id(same_as: Any) -> str | None:
    """sourceInfo.sameAs points at the repository's own NDE record (.../resources?id=dde_...)."""
    for url in same_as if isinstance(same_as, list) else [same_as]:
        if isinstance(url, str) and "resources?id=" in url:
            ids = parse_qs(urlparse(url).query).get("id")
            if ids:
                return ids[0]
    return None


def _normalized_fields(mapping: dict[str, Any], prefix: str = "") -> set[str]:
    """Keyword fields with a lowercase normalizer, so filters on them ignore case."""
    found: set[str] = set()
    for name, spec in (mapping or {}).items():
        if not isinstance(spec, dict):
            continue
        path = f"{prefix}.{name}" if prefix else name
        if spec.get("normalizer"):
            found.add(path)
        found |= _normalized_fields(spec.get("properties") or {}, path)
    return found


def condense_source_metadata(metadata: dict[str, Any]) -> dict[str, Any]:
    """Keep only what the tools show from the full /v1/metadata response."""
    sources: dict[str, dict[str, Any]] = {}
    normalized: set[str] = set()
    for key, source in (metadata.get("src") or {}).items():
        info = source.get("sourceInfo") or {}
        stats = source.get("stats") or {}
        normalized |= _normalized_fields(source.get("mapping") or {})
        name = info.get("name") or key
        sources[name] = {
            "key": key,
            "name": name,
            "abstract": info.get("abstract"),
            "genre": info.get("genre"),
            "url": info.get("url"),
            "catalog_id": _catalog_record_id(info.get("sameAs")),
            "harvested": str(source.get("version") or "")[:10] or None,
            "count": sum(v for v in stats.values() if isinstance(v, int)),
        }
    return {
        "sources": sources,
        "normalized_fields": sorted(normalized),
        "build_date": metadata.get("build_date"),
        "total": (metadata.get("stats") or {}).get("total"),
    }
