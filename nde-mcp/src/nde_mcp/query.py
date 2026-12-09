"""Turn tool arguments into NDE API parameters and portal links.

Filters use the same string format as the portal's `filters` URL parameter and
the API's `extra_filter` (src/views/search/components/filters/utils/query-string.ts
in nde-portal): `(field:("a" OR "b")) AND (date:["2020-01-01" TO *])`.
"""

from __future__ import annotations

import calendar
import datetime
import difflib
import re
from typing import Any
from urllib.parse import quote, urlencode

RESOURCE_TYPES = ("Dataset", "Sample", "ComputationalTool", "DataCollection", "ResourceCatalog")
SORTS = {"relevance": None, "newest": "-date", "oldest": "date"}
MATCH_ALL = "__all__"

_FIELD_RE = re.compile(r"^@?[A-Za-z_][A-Za-z0-9_]*(?:\.@?[A-Za-z_][A-Za-z0-9_]*)*$")
_DATE_RE = re.compile(r"^(\d{4})(?:-(\d{2})(?:-(\d{2}))?)?$")
# Lucene query-string specials, plus whitespace, which must be escaped in an unquoted term.
_LUCENE_SPECIAL = set('+-=&|><!(){}[]^"~*?:\\/ \t')
_HIDDEN_FIELD_PREFIXES = ("ibmGranite", "@context", "_meta")


class QueryInputError(ValueError):
    """Bad tool input; the message tells the model how to fix it."""


_BOOLEAN_RE = re.compile(r"\b(AND|OR|NOT)\b")
# What the portal escapes in typed queries (nde-portal src/utils/querystring-helpers.ts), plus
# the characters that break parsing when unbalanced. `*` stays a wildcard.
_PLAIN_ESCAPES = set('+-=&|><!(){}[]^~?:\\/"')


def search_text(query: str | None) -> str:
    """The `q` to send: `/` outside quotes is escaped, since Lucene reads it as a regex.

    Without this, plain terms such as HIV/AIDS or A/H1N1 fail with a parse error.
    """
    text = (query or "").strip()
    if not text:
        return MATCH_ALL
    out: list[str] = []
    in_quotes = False
    previous = ""
    for ch in text:
        if ch == '"' and previous != "\\":
            in_quotes = not in_quotes
        out.append("\\/" if ch == "/" and not in_quotes and previous != "\\" else ch)
        previous = ch
    return "".join(out)


def is_plain_query(query: str) -> bool:
    """No field syntax, boolean operators or quoted phrases: the caller meant plain keywords."""
    return ":" not in query and '"' not in query and not _BOOLEAN_RE.search(query)


def literal_query(query: str) -> str:
    """Escape every reserved character so plain keywords always parse."""
    plain = query.replace("\\/", "/")
    return "".join("\\" + ch if ch in _PLAIN_ESCAPES else ch for ch in plain)


def check_field(field: str) -> str:
    field = field.strip()
    if not _FIELD_RE.match(field):
        raise QueryInputError(f"{field!r} is not a field path. Use dotted names such as species.name.")
    return field


def lucene_value(value: str) -> str:
    """Quote a filter value, or escape it if it uses * or ? wildcards."""
    if "*" in value or "?" in value:
        return "".join("\\" + ch if ch in _LUCENE_SPECIAL and ch not in "*?" else ch for ch in value)
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


def normalize_date(value: str, *, end: bool) -> str:
    """Expand YYYY or YYYY-MM to a full day, so an upper bound covers the whole period.

    Elasticsearch fills a partial `lte` date with January 1st, so "2024" as an upper
    bound would otherwise drop almost all of 2024.
    """
    match = _DATE_RE.match(value.strip())
    if not match:
        raise QueryInputError(f"Dates look like 2021, 2021-06 or 2021-06-30, not {value!r}.")
    year, month, day = match.groups()
    try:
        if day:
            return datetime.date(int(year), int(month), int(day)).isoformat()
        if month:
            last = calendar.monthrange(int(year), int(month))[1] if end else 1
            return datetime.date(int(year), int(month), last).isoformat()
    except ValueError as exc:
        raise QueryInputError(f"{value!r} is not a real date.") from exc
    return f"{year}-12-31" if end else f"{year}-01-01"


# Repositories whose download links (distribution.contentUrl) lead to a web page or a metadata
# service rather than to files. GEO series link only to their page, but GEO samples also link
# their supplementary files, so GEO is excluded for every type but Sample.
PAGE_LINK_REPOSITORIES = (
    "NCBI BioProject",
    "Omics Discovery Index (OmicsDI)",
    "ProteomeXchange",
    "Mass Spectrometry Interactive Virtual Environment (MassIVE)",
    "NICHD Data and Specimen Hub (NICHD DASH)",
    "Project Tycho",
)
GEO_NAME = "NCBI Gene Expression Omnibus (NCBI GEO)"
FILES_CLAUSE = (
    "(_exists_:distribution.contentUrl"
    " AND NOT includedInDataCatalog.name:(" + " OR ".join(f'"{r}"' for r in PAGE_LINK_REPOSITORIES) + ")"
    f' AND NOT (includedInDataCatalog.name:"{GEO_NAME}" AND NOT @type:"Sample"))'
)


def with_files_clause(extra_filter: str) -> str:
    """Add the files-only clause: records that link straight to files, not only to a page."""
    return " AND ".join(part for part in (extra_filter, FILES_CLAUSE) if part)


def build_filter(
    *,
    filters: dict[str, str | list[str]] | None = None,
    types: list[str] | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
) -> str:
    """Build the `extra_filter` string; fields are AND-ed, values of one field OR-ed."""
    clauses: list[str] = []
    if types:
        clauses.append("(@type:(" + " OR ".join(f'"{t}"' for t in dict.fromkeys(types)) + "))")
    for raw_field, raw_values in (filters or {}).items():
        field = check_field(raw_field)
        values = [raw_values] if isinstance(raw_values, str) else list(raw_values or [])
        values = [v for v in (str(x).strip() for x in values) if v]
        if not values:
            continue
        clauses.append(f"({field}:(" + " OR ".join(lucene_value(v) for v in values) + "))")
    if date_from or date_to:
        low = f'"{normalize_date(date_from, end=False)}"' if date_from else "*"
        high = f'"{normalize_date(date_to, end=True)}"' if date_to else "*"
        clauses.append(f"(date:[{low} TO {high}])")
    return " AND ".join(clauses)


def portal_search_url(portal: str, query: str, extra_filter: str, semantic: bool = False) -> str:
    params = {"q": query}
    if extra_filter:
        params["filters"] = extra_filter
    if semantic:
        params["use_ai_search"] = "true"
    return f"{portal}/search?{urlencode(params, quote_via=quote)}"


def portal_record_url(portal: str, record_id: str) -> str:
    return f"{portal}/resources?id={quote(record_id, safe='')}"


REPOSITORY_FIELD = "includedInDataCatalog.name"
_TRAILING_ABBREVIATION = re.compile(r"\(([^()]+)\)\s*$")


def _alias_key(text: str) -> str:
    return _SPACE.sub(" ", text).strip().lower()


_SPACE = re.compile(r"\s+")


def repository_aliases(names: list[str]) -> dict[str, set[str]]:
    """Short forms of each repository name: any case, the abbreviation in parentheses
    ("ImmPort", "NCBI GEO", "GEO"), and the long form without it."""
    index: dict[str, set[str]] = {}
    for name in names:
        keys = {_alias_key(name)}
        match = _TRAILING_ABBREVIATION.search(name)
        if match:
            abbreviation = _alias_key(match.group(1))
            keys |= {abbreviation, _alias_key(name[: match.start()])}
            if abbreviation.startswith("ncbi "):
                keys.add(abbreviation[5:])
        for key in keys:
            index.setdefault(key, set()).add(name)
    return index


def resolve_repository(value: str, names: list[str], index: dict[str, set[str]]) -> str:
    """The exact repository name a value stands for, or the value unchanged."""
    if value in names or "*" in value or "?" in value:
        return value
    matches = index.get(_alias_key(value)) or set()
    return next(iter(matches)) if len(matches) == 1 else value


def visible_fields(mapping: dict[str, Any]) -> list[str]:
    return [f for f in mapping if not f.startswith(_HIDDEN_FIELD_PREFIXES)]


def _unknown_field(field: str, mapping: dict[str, Any]) -> QueryInputError:
    close = difflib.get_close_matches(field, visible_fields(mapping), n=4, cutoff=0.6)
    hint = f" Did you mean {', '.join(close)}?" if close else " Use find_fields to look up field names."
    return QueryInputError(f"NDE has no field {field!r}.{hint}")


def _children(field: str, mapping: dict[str, Any], limit: int = 10) -> list[str]:
    depth = field.count(".") + 1
    return [k for k in mapping if k.startswith(field + ".") and k.count(".") == depth][:limit]


def check_known_field(field: str, mapping: dict[str, Any] | None) -> str:
    """Accept any indexed field path, objects included (for choosing fields to return)."""
    field = check_field(field)
    if mapping and field != "_id" and field not in mapping:
        raise _unknown_field(field, mapping)
    return field


def resolve_filter_field(field: str, mapping: dict[str, Any] | None) -> str:
    """Check a filter field against the index mapping; objects resolve to their .name."""
    field = check_field(field)
    if not mapping or field == "_id":
        return field
    spec = mapping.get(field)
    if spec is None:
        raise _unknown_field(field, mapping)
    if spec.get("type") == "object":
        if f"{field}.name" in mapping:
            return f"{field}.name"
        raise QueryInputError(
            f"{field} is an object; filter on one of its fields: {', '.join(_children(field, mapping))}."
        )
    return field


def resolve_count_field(field: str, mapping: dict[str, Any] | None) -> tuple[str, str, str | None]:
    """Map a requested field to (api_field, kind, note), kind being "terms" or "date"."""
    field = check_field(field)
    if not mapping:
        return field, "terms", None
    spec = mapping.get(field)
    if spec is None:
        raise _unknown_field(field, mapping)
    kind = spec.get("type")
    if kind == "date":
        return field, "date", None
    if kind == "object":
        name = f"{field}.name"
        if mapping.get(name, {}).get("type") == "keyword":
            return name, "terms", f"counted {name}"
        raise QueryInputError(
            f"{field} is an object; count one of its fields: {', '.join(_children(field, mapping))}."
        )
    if kind == "text":
        for sub in ("keyword", "raw"):
            if (spec.get("fields") or {}).get(sub, {}).get("type") == "keyword":
                return f"{field}.{sub}", "terms", f"counted exact values of {field}"
        raise QueryInputError(
            f"{field} is free text, so it has no values to count. Search it with search_resources instead."
        )
    if kind == "dense_vector":
        raise QueryInputError(f"{field} is an embedding vector, not a countable field.")
    return field, "terms", None
