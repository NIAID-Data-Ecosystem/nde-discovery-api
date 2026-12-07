from nde_mcp.api import condense_source_metadata
from nde_mcp.render import (
    clean_text,
    render_histogram,
    render_record,
    render_repositories,
    render_search,
)

from .conftest import load

PORTAL = "https://portal.test"


def test_clean_text_strips_tags_but_not_comparisons():
    assert clean_text("<p>Age <5 and >10</p>", 100) == "Age <5 and >10"
    assert clean_text("a" * 50, 10) == "aaaaaaaaa…"


def test_search_results_are_compact_and_linked():
    data = load("search_influenza.json")
    text = render_search(data, offset=0, semantic=False, sort="relevance", link="LINK", portal=PORTAL)
    assert text.startswith(f"{data['total']:,} records match; showing 1-3")
    for hit in data["hits"]:
        assert f"id: {hit['_id']} · {PORTAL}/resources?id={hit['_id']}" in text
    assert "More: call again with offset=3." in text
    assert len(text) < 4000


def test_semantic_results_say_the_total_is_not_a_count():
    data = {"total": 1000, "hits": load("search_influenza.json")["hits"][:1]}
    text = render_search(data, offset=0, semantic=True, sort="relevance", link="L", portal=PORTAL)
    assert "not a count" in text


def test_record_drops_bookkeeping_and_duplicates():
    doc = load("record_sdy2746.json")["hits"][0]
    text = render_record(doc, PORTAL)
    assert text.startswith(f"id: sdy2746\nportal: {PORTAL}/resources?id=sdy2746\nname: ")
    for noise in ("ibmGranite", "_ignored", "fromEXTRACT", "isCurated", "_score"):
        assert noise not in text
    assert "abstract:" not in text  # same text as the description
    assert "infectiousAgent: Influenza A virus [11320]" in text
    assert "funding:" in text and "COLLABORATIVE INFLUENZA VACCINE INNOVATION CENTER" in text


def test_large_records_are_capped():
    doc = load("record_pathoplexus_rsv_a.json")["hits"][0]
    text = render_record(doc, PORTAL)
    assert len(text) <= 40_200
    assert "more" in text  # long lists say how much was left out


def test_histogram_summarizes_early_years():
    agg = load("counts_tuberculosis.json")["facets"]["hist_dates"]
    text = render_histogram("date", agg, "year", max_buckets=5)
    lines = text.splitlines()
    assert lines[0] == "date by year:"
    assert "earlier years" in lines[1]
    assert len(lines) == 7


def test_repositories_join_counts_with_source_metadata():
    info = condense_source_metadata(load("metadata_subset.json"))
    text = render_repositories(load("repository_counts.json"), info)
    assert "NCBI Gene Expression Omnibus (NCBI GEO)" in text
    known = next(iter(info["sources"].values()))
    if known.get("catalog_id"):
        assert f"repository record: {known['catalog_id']}" in text
    assert "species.name" in info["normalized_fields"]
