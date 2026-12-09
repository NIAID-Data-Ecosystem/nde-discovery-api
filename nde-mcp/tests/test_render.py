from nde_mcp.api import condense_source_metadata
from nde_mcp.render import (
    clean_text,
    files_summary,
    render_histogram,
    render_record,
    render_repositories,
    render_search,
    short_format,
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


def test_files_summary_tells_files_from_pages():
    page = "https://www.ncbi.nlm.nih.gov/geo/query/acc.cgi?acc=GSE1"
    assert files_summary({"url": page, "distribution": {"contentUrl": page}}) == "none linked; only the repository's page"
    geo_sample = {
        "distribution": [
            {"contentUrl": "https://www.ncbi.nlm.nih.gov/geo/query/acc.cgi?acc=GSM1"},
            {"contentUrl": "ftp://ftp.ncbi.nlm.nih.gov/geo/samples/GSM1nnn/GSM1/suppl/GSM1_counts.tsv.gz"},
            {"contentUrl": "ftp://ftp.ncbi.nlm.nih.gov/geo/samples/GSM1nnn/GSM1/suppl/GSM1_matrix.mtx.gz"},
        ]
    }
    assert files_summary(geo_sample) == "2 links (TSV.GZ, MTX.GZ)"
    pdb = {
        "distribution": [
            {"contentUrl": "https://www.rcsb.org/fasta/entry/6D32", "encodingFormat": "FASTA"},
            {"contentUrl": "https://files.rcsb.org/download/6D32.cif", "encodingFormat": "PDBx/mmCIF"},
        ]
    }
    assert files_summary(pdb) == "2 links (FASTA, PDBx/mmCIF)"
    assert files_summary({"distribution": {"contentUrl": "https://ndownloader.figshare.com/files/1"}}) == "1 link"
    omicsdi = {"distribution": {"contentUrl": "https://www.omicsdi.org/ws/dataset/pride/PXD1", "encodingFormat": "XML"}}
    assert files_summary(omicsdi) == "none linked; only the repository's page"
    dataverse = {
        "distribution": [
            {"name": "a.tab", "encodingFormat": "text/tab-separated-values"},
            {"name": "b.pdf", "encodingFormat": "application/pdf"},
        ]
    }
    assert files_summary(dataverse) == "2 files (TSV, PDF) listed without links"
    assert files_summary({"distribution": [{}]}) == "none listed"


def test_short_format_names():
    assert short_format("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet") == "XLSX"
    assert short_format("text/tab-separated-values") == "TSV"
    assert short_format("application/x-hdf5") == "HDF5"
    assert short_format("csv") == "CSV"
    assert short_format("PDBx/mmCIF") == "PDBx/mmCIF"


def test_search_results_say_how_to_get_data_once_per_repository():
    sra = {"name": "NCBI Sequence Read Archive (NCBI SRA)"}
    hits = [
        {"_id": "ncbi_sra_srp1", "@type": "Dataset", "name": "Reads", "includedInDataCatalog": sra, "distribution": [{}]},
        {"_id": "ncbi_sra_srp2", "@type": "Dataset", "name": "More reads", "includedInDataCatalog": sra},
        {"_id": "biotools_x", "@type": "ComputationalTool", "name": "Tool", "includedInDataCatalog": {"name": "bio.tools"}},
    ]
    text = render_search({"total": 3, "hits": hits}, offset=0, semantic=False, sort="relevance", link="L", portal=PORTAL)
    assert text.count("files: none listed") == 2
    assert "files:" not in text.split("3. Tool")[1]  # software has no data files
    assert text.count("SRA Toolkit") == 1
    assert "Getting the data:\n- NCBI Sequence Read Archive (NCBI SRA): reads download" in text


def test_record_says_how_to_get_the_data_after_access():
    doc = load("record_sdy2746.json")["hits"][0]
    text = render_record(doc, PORTAL)
    note = "how to get the data: files download from ImmPort after signing in with a free ImmPort account."
    assert text.index("conditionsOfAccess: Closed") < text.index(note) < text.index("description:")
