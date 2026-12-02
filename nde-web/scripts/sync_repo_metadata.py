"""Sync per-repo metadata JSON files from curated sources.

Each repo (a NDE data source such as ``ndex``, ``immport``, ``mwccs``) is
represented by a JSON file under ``nde-web/repo_metadata/<key>.json``. The
files are the single source of truth at runtime (loaded by
``NDESourceHandler``). This script regenerates / updates those files by
merging, in order of increasing precedence:

    1. the existing per-repo JSON on disk, if present
    2. the legacy ``source_info`` dict inside ``handlers.py``, if still
       present (used for the initial bootstrap; a no-op afterward)
    3. supplementary fields from the optional priority sheet
    4. nonblank descriptive fields from ``RepoMetaCuration - resource_base.tsv``
       (matched by source name, aliases, identifiers, URL, or sameAs)

On production, only rows with ``_ProdApproved? = TRUE`` update source metadata.
Other rows keep their existing production JSON unchanged. The separate
``_ResCatProdApproved?`` flag controls whether ``sameAs`` may link the source
to a DDE ResourceCatalog record. ``identifier`` is the source key after the
last pipe in the sheet's ``identifier`` column, or an empty string when that
cell has no pipe. ``name`` is preserved because the portal uses it as the
exact ``includedInDataCatalog.name`` search filter; only
``sync_prod_approvals.py --activate-source-names`` changes it.
``_RepoMatcherApproved`` (internal, not schema.org) follows the sheet for every
matched row, approved or not: it is true only when the sheet's
``_RepoMatcherApproved`` cell is TRUE, and the portal's Repository Matcher lists
only those sources.
Source keys, schema mappings, schedules, and ingestion settings are preserved.

Every sync except a dry run, including one limited by ``--source``, also
refreshes ``_repo_matcher_approved_catalogs.json`` in the same directory: the
DDE ResourceCatalog IDs that approved rows link through ``sameAs``, whatever
the rows' ``_ProdApproved?`` values. Some
approved repositories are not harvested sources, so the portal lists them
only as catalog records. The query API (``pipeline.NDEFormatter``) sets
``_RepoMatcherApproved`` on ResourceCatalog records from this file: true for
a listed ID, false for every other catalog.

Usage:
    python nde-web/scripts/sync_repo_metadata.py
    python nde-web/scripts/sync_repo_metadata.py --source uniprot
"""

from __future__ import annotations

import argparse
import ast
import csv
import json
import re
import warnings
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from resource_base import (
    RESOURCE_BASE_TSV,
    load_resource_base_rows,
    row_source_candidates,
    source_identifier,
    split_alternate_names,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
HANDLERS_PY = REPO_ROOT / "nde-web" / "handlers.py"
REPO_METADATA_DIR = REPO_ROOT / "nde-web" / "repo_metadata"
# Read by pipeline.NDEFormatter. The leading underscore keeps the source loaders
# from treating it as a source.
REPO_MATCHER_CATALOGS_FILE = "_repo_matcher_approved_catalogs.json"
PRIORITY_TSV = REPO_ROOT / "Priority repo metadata - ResourceCatalog.tsv"

# Priority sheet column header -> NDE source key. Other columns are ignored
# unless their supplements have been reviewed for this metadata workflow.
PRIORITY_SHEET_COLUMNS: dict[str, str] = {
    "ImmuneSpace": "immunespace",
    "BV-BRC": "bv_brc",
    "MACS/WIHS (MWCCS)": "mwccs",
}

# Field order used when writing each JSON file. Fields not listed are
# appended alphabetically at the end. Order mirrors the ResourceCatalog
# schema with NDE-specific fields (schedule, schema, parentCollection) at
# the bottom.
FIELD_ORDER = [
    "_id",
    "name",
    "alternateName",
    "identifier",
    "url",
    "sameAs",
    "about",
    "abstract",
    "description",
    "collectionType",
    "genre",
    "conditionsOfAccess",
    "license",
    "usageInfo",
    "inLanguage",
    "version",
    "isAccessibleForFree",
    "hasAPI",
    "hasDownload",
    "creativeWorkStatus",
    "dateCreated",
    "dateModified",
    "datePublished",
    "_RepoMatcherApproved",
    "parentCollection",
    "schedule",
    "_mongoCollection",
    "_mongoFilter",
    "schema",
]


def load_source_info_from_handlers() -> dict[str, dict[str, Any]]:
    """Return ``source_info`` if still hardcoded as a dict literal in
    handlers.py, else {}. Used only for the initial bootstrap; after
    the refactor the assignment becomes a function call and this
    returns {}."""
    src = HANDLERS_PY.read_text()
    tree = ast.parse(src)
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id == "source_info"
            and isinstance(node.value, ast.Dict)
        ):
            return ast.literal_eval(node.value)
    return {}


def load_existing_repo_jsons() -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    if not REPO_METADATA_DIR.exists():
        return out
    for path in sorted(REPO_METADATA_DIR.glob("*.json")):
        if path.name.startswith("_"):
            continue
        key = path.stem
        with path.open() as f:
            out[key] = json.load(f)
    return out


def _norm_url(url: str) -> str:
    if not url:
        return ""
    u = url.strip().rstrip("/").lower()
    for prefix in ("https://", "http://"):
        if u.startswith(prefix):
            u = u[len(prefix):]
            break
    return u


def _norm_source_key(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", value.strip().lower()).strip("_")


def _coerce_bool(value: str) -> bool | None:
    v = value.strip().upper()
    if v in ("TRUE", "YES", "1"):
        return True
    if v in ("FALSE", "NO", "0"):
        return False
    return None


def repo_matcher_approved(row: dict[str, str]) -> bool:
    """ODSET's approval for the portal's Repository Matcher.

    The leading underscore marks an internal field, not a schema.org
    property. A blank or unrecognized cell is not an approval.
    """
    return _coerce_bool(row.get("_RepoMatcherApproved") or "") is True


# The shared sheet also describes staging-only content. Inferences are not
# indexed in production, so production source metadata omits their type.
STAGING_ONLY_COLLECTION_TYPES = frozenset({"Inference Repository"})


def _split_collection_types(value: str) -> list[str]:
    """Split the sheet's pipe-separated types; comma-separated also works."""
    types = (part.strip() for part in re.split(r"[|,]", value))
    return [t for t in types if t and t not in STAGING_ONLY_COLLECTION_TYPES]


# Columns in resource_base.tsv mapped to our JSON field names and how to
# coerce the cell value. A coercer of ``None`` means "use string as-is".
RESOURCE_BASE_COLUMNS: dict[str, tuple[str, Any]] = {
    "name": ("name", None),
    "url": ("url", None),
    "sameAs": ("sameAs", None),
    "identifier": ("identifier", source_identifier),
    "alternateName": ("alternateName", split_alternate_names),
    "license": ("license", None),
    "conditionsOfAccess": ("conditionsOfAccess", None),
    "usageInfo": ("usageInfo", None),
    "abstract": ("abstract", None),
    "description": ("description", None),
    "collectionType": ("collectionType", _split_collection_types),
    "hasAPI": ("hasAPI", _coerce_bool),
    "hasDownload": ("hasDownload", None),
    "isAccessibleForFree": ("isAccessibleForFree", _coerce_bool),
    "inLanguage": ("inLanguage", None),
    "version": ("version", None),
    "genre": (
        "genre",
        lambda v: [s.strip() for s in v.split(";") if s.strip()],
    ),
    "dateModified": ("dateModified", None),
    "dateCreated": ("dateCreated", None),
    "datePublished": ("datePublished", None),
    "creativeWorkStatus": ("creativeWorkStatus", None),
}

# These values have behavior outside the descriptive source display. In
# particular, the portal sends ``name`` verbatim as its
# ``includedInDataCatalog.name`` filter, so it changes only together with
# the production allowlist (``sync_prod_approvals.py --activate-source-names``).
RESOURCE_BASE_PRESERVED_FIELDS = frozenset({"name"})


# Priority-sheet properties safe to extract as scalars. Complex object
# fields (funding, author, citation, about, measurementTechnique,
# infectiousAgent, species, variableMeasured, spatialCoverage,
# temporalCoverage, usageInfo, collectionSize, topicCategory, etc.) mix
# free-text with JSON-like
# fragments — they are left to the Phase 3 heuristics pipeline rather
# than parsed heuristically here.
PRIORITY_SCALAR_PROPERTIES: dict[str, tuple[str, Any]] = {
    "collectionType": ("collectionType", _split_collection_types),
    "genre": (
        "genre",
        lambda v: [s.strip() for s in v.split(";") if s.strip()],
    ),
    "doi": ("doi", None),
    "abstract": ("abstract", None),
    "inLanguage": ("inLanguage", None),
    "version": ("version", None),
    "dateCreated": ("dateCreated", None),
    "dateModified": ("dateModified", None),
    "datePublished": ("datePublished", None),
    "date": ("date", None),
    "hasAPI": ("hasAPI", _coerce_bool),
    "hasDownload": ("hasDownload", None),
    "isAccessibleForFree": ("isAccessibleForFree", _coerce_bool),
    "alternateName": (
        "alternateName",
        lambda v: [
            s.strip(" []\"'")
            for s in v.split(",")
            if s.strip(" []\"'")
        ],
    ),
}


def _clean_date_cell(value: str) -> str | None:
    """Priority-sheet date cells often look like '"2023-04-05"' with
    trailing annotations. Extract the first ISO-ish date if present."""
    import re
    m = re.search(r"(\d{4}-\d{2}-\d{2})", value)
    if m:
        return m.group(1)
    m = re.search(r'"(\d{4})"', value)
    if m:
        return m.group(1)
    return None


def load_priority_sheet_by_key() -> dict[str, dict[str, Any]]:
    """Return priority-sheet scalars keyed by NDE source key.

    The sheet is row-major (one property per row, one column per repo).
    Only the scalar properties in ``PRIORITY_SCALAR_PROPERTIES`` are
    extracted; everything else is left to the heuristics layer.
    """
    if not PRIORITY_TSV.exists():
        return {}
    out: dict[str, dict[str, Any]] = {
        key: {} for key in PRIORITY_SHEET_COLUMNS.values()
    }
    with PRIORITY_TSV.open() as f:
        reader = csv.reader(f, delimiter="\t")
        header = next(reader)
        header = [h.strip() for h in header]
        col_to_key: dict[int, str] = {}
        for i, h in enumerate(header):
            if h in PRIORITY_SHEET_COLUMNS:
                col_to_key[i] = PRIORITY_SHEET_COLUMNS[h]
        prop_col = header.index("Property") if "Property" in header else 0
        for row in reader:
            if len(row) <= prop_col:
                continue
            prop = row[prop_col].strip()
            if prop not in PRIORITY_SCALAR_PROPERTIES:
                continue
            field, coercer = PRIORITY_SCALAR_PROPERTIES[prop]
            for col_idx, key in col_to_key.items():
                if col_idx >= len(row):
                    continue
                raw = row[col_idx].strip()
                if not raw:
                    continue
                if field in ("dateCreated", "dateModified", "datePublished"):
                    cleaned = _clean_date_cell(raw)
                    if cleaned is None:
                        continue
                    out[key][field] = cleaned
                    continue
                value = coercer(raw) if coercer else raw
                if value is None or value == "" or value == []:
                    continue
                out[key][field] = value
    return {k: v for k, v in out.items() if v}


def resource_base_record(row: dict[str, str]) -> dict[str, Any]:
    """Extract the source identifier and approved descriptive fields."""
    # Unlike other fields, an identifier cell without a key clears the old value.
    record: dict[str, Any] = {"identifier": ""}
    for col, (field, coercer) in RESOURCE_BASE_COLUMNS.items():
        if field in RESOURCE_BASE_PRESERVED_FIELDS:
            continue
        if field == "sameAs" and row.get("_ResCatProdApproved?") != "TRUE":
            continue
        raw = (row.get(col) or "").strip()
        if not raw:
            continue
        value = coercer(raw) if coercer else raw
        if value is not None and value != "" and value != []:
            record[field] = value
    return record


def dde_catalog_id(same_as: str) -> str | None:
    """Return the DDE record ID in a portal resource link, such as
    ``https://data.niaid.nih.gov/resources?id=dde_42e839db86d4166d``."""
    parsed = urlsplit(same_as.strip())
    if parsed.path.rstrip("/") != "/resources":
        return None
    values = parse_qs(parsed.query).get("id", [])
    if len(values) == 1 and re.fullmatch(r"dde_[0-9a-f]+", values[0]):
        return values[0]
    return None


def repo_matcher_catalogs(rows: list[dict[str, str]]) -> dict[str, str]:
    """Map the DDE ResourceCatalog IDs of approved rows to the rows' names.

    Uses the same rule as ``_RepoMatcherApproved``: only a TRUE cell
    approves. The names are only there to make the file easy to review.
    """
    approvals: dict[str, bool] = {}
    catalogs: dict[str, str] = {}
    for row in rows:
        catalog_id = dde_catalog_id(row.get("sameAs") or "")
        if catalog_id is None:
            continue
        approved = _coerce_bool(row.get("_RepoMatcherApproved") or "") is True
        if approvals.setdefault(catalog_id, approved) != approved:
            raise RuntimeError(
                f"{catalog_id}: rows linking this catalog disagree on "
                "_RepoMatcherApproved"
            )
        if approved:
            catalogs.setdefault(catalog_id, row.get("name", "").strip())
    return dict(sorted(catalogs.items()))


def find_resource_base_row(
    rows: list[dict[str, str]],
    key: str,
    data: dict[str, Any],
) -> dict[str, str] | None:
    """Match a unique row, including sources whose curated URL has changed.

    Prefer names and aliases before shared identifiers/URLs so VEuPath
    Collections and VEuPathDB remain separate. Never choose an arbitrary
    row when a match is ambiguous.
    """
    names = {_norm_source_key(key), _norm_source_key(data.get("name", ""))} - {""}
    same_as = data.get("sameAs", [])
    if isinstance(same_as, str):
        same_as = [same_as]
    identifiers = set(data.get("identifier", "").split("|"))
    identifiers.update(data.get("alternateName", []))
    identifiers = {_norm_source_key(value) for value in identifiers} - {""}
    predicates = (
        lambda row: _norm_source_key(row.get("name", "")) in names,
        lambda row: any(
            _norm_source_key(alias) in names
            for alias in split_alternate_names(row.get("alternateName", ""))
        ),
        lambda row: _norm_source_key(key) in {
            _norm_source_key(value) for value in row.get("identifier", "").split("|")
        },
        lambda row: bool(data.get("url"))
        and _norm_url(row.get("url", "")) == _norm_url(data["url"]),
        lambda row: bool(row.get("sameAs")) and row["sameAs"] in same_as,
        lambda row: bool(identifiers.intersection(
            _norm_source_key(value) for value in row_source_candidates(row)
        )),
    )
    ambiguous = False
    for predicate in predicates:
        matches = [row for row in rows if predicate(row)]
        if len(matches) == 1:
            return matches[0]
        ambiguous = ambiguous or len(matches) > 1
    reason = "ambiguous resource_base matches" if ambiguous else "no resource_base match"
    warnings.warn(f"{key}: {reason}; preserving existing metadata.", stacklevel=2)
    return None


# Fields originally hand-maintained inside handlers.py. These are the
# parity floor for the legacy/priority-sheet merge. RepoMetaCuration's
# descriptive fields are applied separately and are authoritative on staging.
HANDLERS_PROTECTED_FIELDS = frozenset({
    "name",
    "abstract",
    "description",
    "url",
    "identifier",
    "conditionsOfAccess",
    "genre",
    "schedule",
    "schema",
    "parentCollection",
})

# Fields where the curation TSVs are authoritative and should overwrite
# the handlers.py floor. Use sparingly — these fields lose their parity
# guarantee in exchange for picking up richer values curated in the
# spreadsheets (e.g. ``genre`` multi-category lists like
# ``["IID", "Omics", ...]``).
TSV_OVERRIDES = frozenset({"genre"})


def merge(into: dict[str, Any], overlay: dict[str, Any]) -> None:
    """Fill blanks in ``into`` from ``overlay``; ``TSV_OVERRIDES`` fields
    overwrite unconditionally."""
    for key, value in overlay.items():
        if key in TSV_OVERRIDES:
            into[key] = value
        elif key not in into or into[key] in (None, "", [], {}):
            into[key] = value


def merge_update(into: dict[str, Any], overlay: dict[str, Any]) -> None:
    """Overlay wins for non-protected fields; protected fields are only
    filled when blank; ``TSV_OVERRIDES`` always overwrite. Used when
    ``overlay`` is authoritative curated data (e.g. the priority sheet).
    """
    for key, value in overlay.items():
        if key in TSV_OVERRIDES:
            into[key] = value
        elif key in HANDLERS_PROTECTED_FIELDS:
            if key not in into or into[key] in (None, "", [], {}):
                into[key] = value
        else:
            into[key] = value


def order_fields(data: dict[str, Any]) -> dict[str, Any]:
    ordered: dict[str, Any] = {}
    for field in FIELD_ORDER:
        if field in data:
            ordered[field] = data[field]
    for field in sorted(data.keys()):
        if field not in ordered:
            ordered[field] = data[field]
    return ordered


def build(
    resource_base_tsv: Path | None = None,
    rows: list[dict[str, str]] | None = None,
) -> dict[str, dict[str, Any]]:
    """Build the merged per-repo metadata dict from the TSV or its ``rows``."""
    repos = load_existing_repo_jsons()
    legacy = load_source_info_from_handlers()
    for key, data in legacy.items():
        repos.setdefault(key, {})
        merge(repos[key], data)
    if rows is None:
        rows = load_resource_base_rows(
            resource_base_tsv if resource_base_tsv is not None else RESOURCE_BASE_TSV
        )
    priority_by_key = load_priority_sheet_by_key()
    # Keep existing production metadata for sources whose new curation is not
    # approved. Approved rows may update descriptive fields, but an unapproved
    # DDE ResourceCatalog must never be linked into sourceInfo via sameAs.
    for key, data in repos.items():
        data.setdefault("_id", key)
        tsv_row = find_resource_base_row(rows, key, data)
        if tsv_row is None:
            continue
        # ODSET's matcher approval doesn't wait for _ProdApproved?, so a
        # withdrawn approval takes effect even while curation is on hold.
        data["_RepoMatcherApproved"] = repo_matcher_approved(tsv_row)
        if tsv_row.get("_ProdApproved?") != "TRUE":
            continue
        priority_row = priority_by_key.get(key)
        if priority_row:
            merge_update(data, priority_row)
        if tsv_row.get("_ResCatProdApproved?") != "TRUE":
            data.pop("sameAs", None)
        data.update(resource_base_record(tsv_row))
    return repos


def _serialized(data: dict[str, Any]) -> str:
    return json.dumps(data, indent=2, ensure_ascii=False) + "\n"


def write(repos: dict[str, dict[str, Any]]) -> list[Path]:
    REPO_METADATA_DIR.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for key, data in sorted(repos.items()):
        ordered = order_fields(data)
        path = REPO_METADATA_DIR / f"{key}.json"
        payload = _serialized(ordered)
        if path.exists() and path.read_text() == payload:
            continue
        with path.open("w") as f:
            f.write(payload)
        written.append(path)
    return written


def write_repo_matcher_catalogs(catalogs: dict[str, str]) -> Path | None:
    """Write the approved catalogs; return None when the file is unchanged."""
    REPO_METADATA_DIR.mkdir(parents=True, exist_ok=True)
    path = REPO_METADATA_DIR / REPO_MATCHER_CATALOGS_FILE
    payload = _serialized(catalogs)
    if path.exists() and path.read_text() == payload:
        return None
    path.write_text(payload)
    return path


def filter_repos(
    repos: dict[str, dict[str, Any]],
    source: str | None,
) -> dict[str, dict[str, Any]]:
    if source is None:
        return repos
    key = _norm_source_key(source)
    if key not in repos:
        raise KeyError(key)
    return {key: repos[key]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build in memory and print a summary without writing files.",
    )
    parser.add_argument(
        "--resource-base-tsv",
        type=Path,
        default=RESOURCE_BASE_TSV,
        help="Path to RepoMetaCuration - resource_base.tsv (relative to the repository root).",
    )
    parser.add_argument(
        "--source",
        help=(
            "Only write this source key. Default: all sources. The Repository "
            "Matcher catalog list is refreshed either way."
        ),
    )
    args = parser.parse_args(argv)
    resource_base_tsv = args.resource_base_tsv
    if not resource_base_tsv.is_absolute():
        resource_base_tsv = REPO_ROOT / resource_base_tsv
    try:
        rows = load_resource_base_rows(resource_base_tsv)
        repos = build(rows=rows)
        catalogs = repo_matcher_catalogs(rows)
    except (OSError, RuntimeError) as exc:
        parser.error(str(exc))
    try:
        repos = filter_repos(repos, args.source)
    except KeyError as exc:
        print(f"No repo metadata found for source {exc.args[0]!r}")
        return 1
    if args.dry_run:
        print(f"Would write {len(repos)} repo metadata files")
        for key in sorted(repos):
            print(f"  {key}: {len(repos[key])} fields")
        print(f"Would list {len(catalogs)} approved Repository Matcher catalogs")
        return 0
    written = write(repos)
    rel = REPO_METADATA_DIR.relative_to(REPO_ROOT)
    print(f"Wrote {len(written)} files to {rel}")
    if write_repo_matcher_catalogs(catalogs):
        print(
            f"Wrote {len(catalogs)} approved catalogs to "
            f"{rel / REPO_MATCHER_CATALOGS_FILE}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
