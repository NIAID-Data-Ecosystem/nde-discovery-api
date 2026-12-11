"""Render NDE API responses as compact text for a model to read.

Full records run from 1 KB to over 100 KB of JSON-LD, so everything here trims:
short descriptions in search results, capped lists, and dropped bookkeeping keys.
"""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

from nde_mcp.query import portal_record_url

_TAG_RE = re.compile(r"</?[A-Za-z][A-Za-z0-9]*(?:\s[^<>]*)?/?>")
_SPACE_RE = re.compile(r"\s+")


def clean_text(value: Any, limit: int) -> str:
    """Collapse whitespace, drop HTML tags, and shorten to `limit` characters."""
    text = _SPACE_RE.sub(" ", _TAG_RE.sub(" ", str(value))).strip()
    if len(text) <= limit:
        return text
    return text[: limit - 1].rstrip() + "…"


def as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def names(value: Any, limit: int) -> str | None:
    """`a; b; c (+2 more)` from a value or list of values/objects with a name."""
    seen: list[str] = []
    for item in as_list(value):
        if isinstance(item, dict):
            item = item.get("name") or item.get("identifier")
        if item is None or item == "":
            continue
        text = clean_text(item, 120)
        if text not in seen:
            seen.append(text)
    if not seen:
        return None
    more = len(seen) - limit
    return "; ".join(seen[:limit]) + (f" (+{more} more)" if more > 0 else "")


# --------------------------------------------------------------------------- search

# Fields requested for search hits; everything else stays on the server.
HIT_FIELDS = (
    "name",
    "@type",
    "date",
    "description",
    "includedInDataCatalog.name",
    "conditionsOfAccess",
    "url",
    "distribution.contentUrl",
    "distribution.encodingFormat",
    "distribution.name",
    "infectiousAgent.name",
    "species.name",
    "healthCondition.name",
    "measurementTechnique.name",
    "sampleType.name",
    "isBasisFor.identifier",
    "topicCategory.name",
    "programmingLanguage",
    "applicationCategory",
    "genre",
)

_HIT_FACTS = (
    ("access", "conditionsOfAccess", 1),
    ("pathogen", "infectiousAgent", 3),
    ("species", "species", 3),
    ("disease", "healthCondition", 3),
    ("technique", "measurementTechnique", 3),
    ("sample type", "sampleType", 2),
    ("from dataset", "isBasisFor", 2),
    ("topic", "topicCategory", 3),
    ("language", "programmingLanguage", 3),
    ("category", "applicationCategory", 2),
    ("focus", "genre", 4),
)


# --------------------------------------------------------------------------- files and downloads

# Download links that lead to a web page or a metadata service rather than to files. Matches
# query.PAGE_LINK_REPOSITORIES; a link to the record's own landing page counts as a page too.
_PAGE_LINK_RE = re.compile(
    r"/geo/query/acc\.cgi|ncbi\.nlm\.nih\.gov/bioproject/|ebi\.ac\.uk/ena/browser/view/|omicsdi\.org/ws/"
    r"|massive\.ucsd\.edu/ProteoSAFe/dataset\.jsp|dash\.nichd\.nih\.gov/(?:dataset|study)/|tycho\.pitt\.edu/dataset/",
    re.IGNORECASE,
)
_FORMAT_NAMES = {
    "text/csv": "CSV",
    "text/tab-separated-values": "TSV",
    "text/plain": "text",
    "text/html": "HTML",
    "text/xml": "XML",
    "application/xml": "XML",
    "application/json": "JSON",
    "application/zip": "ZIP",
    "application/x-zip-compressed": "ZIP",
    "application/gzip": "GZIP",
    "application/x-gzip": "GZIP",
    "application/pdf": "PDF",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": "XLSX",
    "application/vnd.ms-excel": "XLS",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": "DOCX",
    "application/msword": "DOC",
    "application/x-stata-syntax": "Stata",
    "application/x-stata": "Stata",
    "application/x-spss-sav": "SPSS",
    "application/x-r-data": "RData",
    "application/octet-stream": "binary",
    "image/jpeg": "JPEG",
    "image/png": "PNG",
    "image/tiff": "TIFF",
}
_MIME_TOP = {"application", "text", "image", "audio", "video", "model", "chemical", "multipart"}
_EXTENSIONS = {
    "bam", "bed", "cif", "csv", "doc", "docx", "dta", "fa", "faa", "fasta", "fastq", "fcs", "fna", "fq",
    "gb", "gbk", "gff", "gtf", "h5", "h5ad", "hdf5", "ipynb", "jpeg", "jpg", "json", "loom", "mat", "mtx",
    "mzml", "nc", "parquet", "pdb", "pdf", "png", "py", "r", "rdata", "rds", "sas7bdat", "sav", "tab",
    "tar", "tif", "tiff", "tsv", "txt", "vcf", "xls", "xlsx", "xml", "zip",
}
_COMPRESSED = {"gz", "bz2", "xz", "zip"}

# How to get the data from repositories whose records link no files, or only a page, or that
# need a sign-in or a request.
DOWNLOAD_NOTES = {
    "NCBI Sequence Read Archive (NCBI SRA)": (
        "reads download with NCBI's SRA Toolkit (prefetch, then fasterq-dump) using the run "
        "accessions (SRR...) on the SRA page; ENA also serves most runs as FASTQ files."
    ),
    "NCBI BioProject": (
        "a BioProject groups other records: its data are in the SRA runs, GEO series, assemblies or "
        "other records linked from its NCBI or ENA page."
    ),
    "NCBI Gene Expression Omnibus (NCBI GEO)": (
        "processed and supplementary files are on the GEO page and its FTP folder; raw reads, if any, "
        "are in SRA, linked from that page."
    ),
    "NCBI Database of Genotypes and Phenotypes (NCBI dbGaP)": (
        "individual-level data are controlled access and need an approved data access request "
        "through dbGaP."
    ),
    "Immunology Database and Analysis Portal (ImmPort)": "files download from ImmPort after signing in with a free ImmPort account.",
    "ImmuneSpace": "files download from ImmPort after signing in with a free ImmPort account.",
    "Vivli": "clinical trial data are requested through Vivli, and requests are reviewed before access.",
    "Mendeley Data": "files are listed on the dataset's Mendeley Data page.",
    "Harvard Dataverse": "files are on the dataset's Dataverse page; restricted files need an access request.",
    "Omics Discovery Index (OmicsDI)": (
        "the link is OmicsDI's metadata; the data are in the original repository (such as PRIDE or "
        "MassIVE), linked from the OmicsDI page."
    ),
    "ProteomeXchange": (
        "the data are in the member repository that holds the dataset (such as PRIDE or MassIVE), "
        "linked from its page."
    ),
    "Mass Spectrometry Interactive Virtual Environment (MassIVE)": "files are on the MassIVE dataset page, which links to its FTP folder.",
    "NICHD Data and Specimen Hub (NICHD DASH)": "data are requested through DASH, and requests are reviewed before access.",
}


def short_format(value: Any) -> str:
    """A file format as a short name: CSV for text/csv, XLSX for the spreadsheet MIME type."""
    text = str(value).strip()
    low = text.lower()
    if low in _FORMAT_NAMES:
        return _FORMAT_NAMES[low]
    top, _, sub = low.partition("/")
    if sub and top in _MIME_TOP:
        sub = re.sub(r"^(?:vnd\.|x-)", "", sub)
        return sub.upper() if len(sub) <= 5 else sub[:24]
    if re.fullmatch(r"[a-z0-9]{1,10}", low):
        return low.upper()
    return text[:24]


def _format_from_url(url: str) -> str | None:
    parts = urlparse(url).path.rsplit("/", 1)[-1].lower().split(".")
    if len(parts) < 2:
        return None
    ext = parts[-1]
    if ext in _COMPRESSED and len(parts) > 2 and parts[-2] in _EXTENSIONS:
        return f"{parts[-2]}.{ext}".upper()
    return ext.upper() if ext in _EXTENSIONS else None


def file_links(doc: dict[str, Any]) -> tuple[list[str | None], int, list[str | None]]:
    """The record's download links, sorted out: formats of links straight to files, the number of
    links that only lead to a page, and formats of files listed with no link."""
    landing = str(doc.get("url") or "").rstrip("/")
    files: list[str | None] = []
    unlinked: list[str | None] = []
    pages = 0
    for item in as_list(doc.get("distribution")):
        if not isinstance(item, dict):
            continue
        url = str(item.get("contentUrl") or "").strip()
        fmt = short_format(item["encodingFormat"]) if item.get("encodingFormat") else None
        if not url:
            if fmt or item.get("name"):
                unlinked.append(fmt)
        elif url.rstrip("/") == landing or _PAGE_LINK_RE.search(url):
            pages += 1
        else:
            files.append(fmt or _format_from_url(url))
    return files, pages, unlinked


def _count_formats(count: int, noun: str, formats: list[str | None]) -> str:
    text = f"{count} {noun}{'' if count == 1 else 's'}"
    counted = Counter(f for f in formats if f)
    shown = [f for f, _ in counted.most_common(4)]
    if shown:
        more = len(counted) - len(shown)
        text += " (" + ", ".join(shown) + (f", +{more} more" if more else "") + ")"
    return text


def files_summary(doc: dict[str, Any]) -> str:
    """One phrase on whether the record links straight to files."""
    files, pages, unlinked = file_links(doc)
    if files:
        return _count_formats(len(files), "link", files)
    if unlinked:
        return _count_formats(len(unlinked), "file", unlinked) + " listed without links"
    if pages:
        return "none linked; only the repository's page"
    return "none listed"


def download_notes(doc: dict[str, Any]) -> list[tuple[str, str]]:
    """(repository, how to get its data) for the record's repositories that need a note."""
    catalogs = [c.get("name") if isinstance(c, dict) else c for c in as_list(doc.get("includedInDataCatalog"))]
    return [(str(name), DOWNLOAD_NOTES[str(name)]) for name in dict.fromkeys(catalogs) if str(name) in DOWNLOAD_NOTES]


# --------------------------------------------------------------------------- search results

_NO_FILES_TYPES = {"ComputationalTool", "ResourceCatalog"}


def render_hit(number: int, hit: dict[str, Any], portal: str) -> str:
    record_id = str(hit.get("_id", ""))
    meta = [str(hit.get("@type") or "record")]
    catalog = names(hit.get("includedInDataCatalog"), 2)
    if catalog:
        meta.append(catalog)
    if hit.get("date"):
        meta.append(str(hit["date"])[:10])
    lines = [
        f"{number}. {clean_text(hit.get('name') or record_id, 200)}",
        f"   {' · '.join(meta)}",
        f"   id: {record_id} · {portal_record_url(portal, record_id)}",
    ]
    facts = []
    for label, key, limit in _HIT_FACTS:
        if text := names(hit.get(key), limit):
            facts.append(f"{label}: {text}")
        if key == "conditionsOfAccess" and hit.get("@type") not in _NO_FILES_TYPES:
            facts.append(f"files: {files_summary(hit)}")
    if facts:
        lines.append("   " + " · ".join(facts))
    description = hit.get("description") or hit.get("abstract")
    if description and not _repeats(description, hit.get("name")):
        lines.append("   " + clean_text(description, 260))
    return "\n".join(lines)


def _repeats(text: Any, other: Any) -> bool:
    """True when `text` adds nothing to `other` (many Figshare items repeat their title)."""
    if not other:
        return False
    a, b = clean_text(text, 10_000).lower(), clean_text(other, 10_000).lower()
    return a == b or b.startswith(a)


def render_search(
    data: dict[str, Any],
    *,
    offset: int,
    semantic: bool,
    sort: str,
    link: str | None,
    portal: str,
) -> str:
    total = int(data.get("total") or 0)
    hits = data.get("hits") or []
    first, last = offset + 1, offset + len(hits)
    if semantic:
        head = (
            f"Semantic search ranked the {total:,} records closest in meaning (this is not a count "
            f"of all matches); showing {first}-{last}."
        )
    else:
        order = "most relevant first" if sort == "relevance" else f"{sort} first"
        head = f"{total:,} {'record matches' if total == 1 else 'records match'}; showing {first}-{last}, {order}."
    parts = [head, f"Portal search: {link}"] if link else [head]
    parts += [render_hit(offset + i + 1, hit, portal) for i, hit in enumerate(hits)]
    notes = dict(note for hit in hits for note in download_notes(hit))
    if notes:
        parts.append("Getting the data:\n" + "\n".join(f"- {name}: {note}" for name, note in notes.items()))
    if last < min(total, 10_000):
        parts.append(f"More: call again with offset={last}.")
    return "\n\n".join(parts)


# --------------------------------------------------------------------------- counts


def render_terms(label: str, agg: dict[str, Any], note: str | None = None) -> str:
    lines = [f"{label}{f' ({note})' if note else ''}:"]
    terms = agg.get("terms") or []
    if not terms:
        lines.append("  (no values)")
    lines += [f"  {t.get('term')}: {t.get('count', 0):,}" for t in terms]
    extras = []
    if agg.get("other"):
        extras.append(f"values not shown: {agg['other']:,} more")
    if agg.get("missing"):
        extras.append(f"records with no value: {agg['missing']:,}")
    if extras:
        lines.append("  " + "; ".join(extras))
    return "\n".join(lines)


def render_histogram(field: str, agg: dict[str, Any], interval: str, max_buckets: int) -> str:
    width = 4 if interval == "year" else 7
    buckets = [(str(t.get("term"))[:width], int(t.get("count", 0))) for t in agg.get("terms") or []]
    lines = [f"{field} by {interval}:"]
    if not buckets:
        return lines[0] + "\n  (no dated records)"
    hidden = buckets[:-max_buckets] if len(buckets) > max_buckets else []
    if hidden:
        lines.append(
            f"  {len(hidden)} earlier {interval}s ({hidden[0][0]} to {hidden[-1][0]}): "
            f"{sum(c for _, c in hidden):,} records"
        )
    lines += [f"  {term}: {count:,}" for term, count in buckets[len(hidden):]]
    return "\n".join(lines)


# --------------------------------------------------------------------------- records


@dataclass(frozen=True)
class Limits:
    text: int = 400  # characters in an ordinary string
    long_text: int = 3000  # characters in description, abstract, ...
    terms: int = 25  # values on one line
    items: int = 12  # list items shown one per line
    total: int = 40_000  # characters in the whole record


DEFAULT_LIMITS = Limits()
FIELD_LIMITS = Limits(text=2000, long_text=20_000, terms=100, items=50, total=60_000)

_LONG_TEXT = {"description", "abstract", "sampleProcess", "creditText"}
_DROP_TOP = {
    "@context",
    "_ignored",
    "_score",
    "_version",
    "_meta",
    "ibmGraniteEmbedding",
    "ibmGraniteEmbeddingModel",
    "ibmGraniteEmbeddingTextHash",
    "ibmGraniteEmbeddingTextVersion",
}
# Bookkeeping that ontology terms and nested objects carry on every occurrence.
_DROP_NESTED = {
    "@type",
    "alternateName",
    "checksum",
    "classification",
    "commonName",
    "curatedBy",
    "displayName",
    "fromEXTRACT",
    "fromGPT",
    "fromPMID",
    "inDefinedTermSet",
    "isCurated",
    "originalName",
}
# Nested @type values worth keeping: they say what a linked item is.
_TYPED = {"Dataset", "ScholarlyArticle", "ComputationalTool", "Sample", "DataCollection", "ResourceCatalog"}
_FIRST = (
    "name",
    "@type",
    "date",
    "includedInDataCatalog",
    "url",
    "doi",
    "identifier",
    "conditionsOfAccess",
    "isAccessibleForFree",
    "license",
)
_THEN = ("description", "abstract")


def _clean(value: dict[str, Any], *, nested: bool) -> dict[str, Any]:
    drop = _DROP_NESTED if nested else _DROP_TOP
    return {k: v for k, v in value.items() if k not in drop and v not in (None, "", [], {})}


def _scalar(value: Any, limit: int) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    return clean_text(value, limit)


def _inline(value: Any, limits: Limits, key: str | None = None) -> str | None:
    """One-line form of a value, or None when it needs a block of its own."""
    if isinstance(value, dict):
        return _inline_dict(value, limits)
    if isinstance(value, list):
        rendered: list[str] = []
        for item in value:
            text = _inline(item, limits, key)
            if text is None:
                return None
            if text and text not in rendered:
                rendered.append(text)
        if len(rendered) > 1 and any(" | " in r for r in rendered):
            return None  # objects with several fields read better one per line
        more = len(rendered) - limits.terms
        return "; ".join(rendered[: limits.terms]) + (f" (+{more} more)" if more > 0 else "")
    return _scalar(value, limits.long_text if key in _LONG_TEXT else limits.text)


def _inline_dict(value: dict[str, Any], limits: Limits) -> str | None:
    tag = f"[{value['@type']}] " if value.get("@type") in _TYPED else ""
    d = _clean(value, nested=True)
    if not d:
        return ""
    if set(d) == {"propertyID", "value"}:
        return f"{_scalar(d['propertyID'], 100)}: {_scalar(d['value'], limits.text)}"
    name = d.pop("name", None)
    parts: list[str] = []
    if name is not None:
        name = _scalar(as_list(name)[0], limits.text)
        if set(d) <= {"identifier", "url"}:
            if d.get("identifier"):
                return f"{tag}{name} [{_scalar(as_list(d['identifier'])[0], 120)}]"
            return f"{tag}{name}"
        parts.append(name)
    for key, item in d.items():
        text = _inline(item, limits, key)
        if text is None or (" | " in text and isinstance(item, (dict, list))):
            return None
        parts.append(f"{key}: {text}")
    line = tag + " | ".join(parts)
    return line if len(line) <= 600 else None


def _block(key: str, value: Any, limits: Limits, indent: int, out: list[str]) -> None:
    pad = "  " * indent
    line = _inline(value, limits, key)
    if line is not None:
        if line:
            out.append(f"{pad}{key}: {line}")
        return
    if isinstance(value, dict):
        out.append(f"{pad}{key}:")
        for sub_key, sub_value in _clean(value, nested=True).items():
            _block(sub_key, sub_value, limits, indent + 1, out)
        return
    items = as_list(value)
    count = f" ({len(items)} items)" if len(items) > limits.items else ""
    out.append(f"{pad}{key}:{count}")
    for item in items[: limits.items]:
        text = _inline(item, limits, key)
        if text is not None:
            if text:
                out.append(f"{pad}  - {text}")
            continue
        sub: list[str] = []
        for sub_key, sub_value in _clean(item, nested=True).items():
            _block(sub_key, sub_value, limits, indent + 2, sub)
        if sub:
            sub[0] = f"{pad}  - {sub[0].lstrip()}"
            out.extend(sub)
    if len(items) > limits.items:
        out.append(f"{pad}  (+{len(items) - limits.items} more; ask for this field with `fields` to see more)")


def render_record(doc: dict[str, Any], portal: str, limits: Limits = DEFAULT_LIMITS) -> str:
    record_id = str(doc.get("_id", ""))
    d = _clean(doc, nested=False)
    d.pop("_id", None)
    if "abstract" in d and "description" in d and _repeats(d["abstract"], d["description"]):
        del d["abstract"]
    out = [f"id: {record_id}", f"portal: {portal_record_url(portal, record_id)}"]
    for key in [k for k in _FIRST if k in d]:
        _block(key, d[key], limits, 0, out)
    if notes := download_notes(doc):
        out.append("how to get the data: " + " ".join(note for _, note in notes))
    for key in [k for k in _THEN if k in d] + sorted(k for k in d if k not in _FIRST and k not in _THEN):
        _block(key, d[key], limits, 0, out)
    text = "\n".join(out)
    if len(text) > limits.total:
        text = (
            text[: limits.total].rsplit("\n", 1)[0]
            + "\n(cut off: this record is very large. Ask for specific fields with `fields`.)"
        )
    return text


# --------------------------------------------------------------------------- repositories and fields


def render_repositories(counts: dict[str, Any], info: dict[str, Any] | None) -> str:
    agg = (counts.get("facets") or {}).get("includedInDataCatalog.name") or {}
    terms = agg.get("terms") or []
    sources = (info or {}).get("sources") or {}
    lines = [
        f"NDE covers {len(terms)} repositories ({int(counts.get('total') or 0):,} public records), "
        "largest first. To filter by one, put its name (or the short name in parentheses) in "
        'filters={"includedInDataCatalog.name": "..."}. The repository record id opens its full '
        "description with get_resource.",
        "",
    ]
    for number, term in enumerate(terms, 1):
        source = sources.get(term.get("term")) or {}
        bits = [f"{int(term.get('count', 0)):,} records"]
        if source.get("genre"):
            bits.append(", ".join(str(g) for g in as_list(source["genre"])[:4]))
        if source.get("harvested"):
            bits.append(f"harvested {source['harvested']}")
        if source.get("catalog_id"):
            bits.append(f"repository record: {source['catalog_id']}")
        lines.append(f"{number}. {term.get('term')} — " + " · ".join(bits))
    return "\n".join(lines)


_NUMBER_TYPES = {"integer", "long", "short", "float", "double", "half_float", "scaled_float", "unsigned_long"}


def describe_field(path: str, spec: dict[str, Any], normalized: set[str]) -> str:
    kind = spec.get("type")
    if kind == "keyword":
        return "exact value, any case" if path in normalized else "exact value, case-sensitive"
    if kind == "text":
        sub = spec.get("fields") or {}
        exact = next(
            (f"{path}.{s}" for s in ("keyword", "raw") if (sub.get(s) or {}).get("type") == "keyword"),
            None,
        )
        return "full text" + (f"; exact values in {exact}" if exact else "")
    if kind == "date":
        return "date"
    if kind == "boolean":
        return "true/false"
    if kind in _NUMBER_TYPES:
        return "number"
    if kind == "object":
        return "object with sub-fields"
    return str(kind)


COMMON_FIELDS = (
    ("@type", "record type: Dataset, Sample, ComputationalTool, DataCollection or ResourceCatalog"),
    ("name", "title"),
    ("description", "free-text description"),
    ("date", "the latest of the record's created, modified and published dates"),
    ("includedInDataCatalog.name", "the repository the record comes from (list_repositories)"),
    ("infectiousAgent.name", "pathogen, as a UniProt taxonomy name"),
    ("species.name", "host or study species, as a UniProt taxonomy name"),
    ("species.commonName", "common species names such as 'human' or 'house mouse'"),
    ("healthCondition.name", "disease, mostly Disease Ontology names"),
    ("measurementTechnique.name", "assay or technique"),
    ("variableMeasured.name", "what was measured"),
    ("topicCategory.name", "EDAM topic"),
    ("funding.funder.name", "funding organization"),
    ("funding.identifier", "grant or award number"),
    ("sourceOrganization.name", "the NIAID program or network behind a record"),
    ("author.name", "authors"),
    ("conditionsOfAccess", "Open, Restricted, Closed, Embargoed or Varied"),
    ("isAccessibleForFree", "whether access is free"),
    ("keywords", "keywords from the source repository"),
    ("sampleType.name", "Samples: the sample material"),
    ("programmingLanguage", "ComputationalTools: language"),
    ("applicationCategory", "ComputationalTools: kind of tool"),
    ("doi", "DOI"),
)
