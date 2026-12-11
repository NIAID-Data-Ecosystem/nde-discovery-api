import pytest

from nde_mcp.query import (
    QueryInputError,
    build_filter,
    is_plain_query,
    literal_query,
    normalize_date,
    portal_record_url,
    portal_search_url,
    repository_aliases,
    resolve_count_field,
    resolve_filter_field,
    resolve_repository,
    search_text,
)

from .conftest import load

MAPPING = load("fields_subset.json")


def test_filter_matches_portal_format():
    assert (
        build_filter(filters={"includedInDataCatalog.name": ["Zenodo", "Figshare"]}, types=["Dataset"])
        == '(@type:("Dataset")) AND (includedInDataCatalog.name:("Zenodo" OR "Figshare"))'
    )


def test_filter_values_are_quoted_and_escaped():
    assert build_filter(filters={"name": 'say "hi" \\ bye'}) == r'(name:("say \"hi\" \\ bye"))'


def test_wildcard_values_stay_unquoted_with_spaces_escaped():
    assert build_filter(filters={"infectiousAgent.name": "influenza a*"}) == r"(infectiousAgent.name:(influenza\ a*))"


def test_empty_values_are_skipped():
    assert build_filter(filters={"species.name": ["", "  "]}) == ""


def test_field_names_cannot_inject_syntax():
    with pytest.raises(QueryInputError):
        build_filter(filters={"name:x OR *": "y"})


@pytest.mark.parametrize(
    ("value", "end", "expected"),
    [
        ("2024", False, "2024-01-01"),
        ("2024", True, "2024-12-31"),
        ("2024-02", True, "2024-02-29"),
        ("2023-02", True, "2023-02-28"),
        ("2024-06-15", True, "2024-06-15"),
    ],
)
def test_partial_dates_cover_the_whole_period(value, end, expected):
    assert normalize_date(value, end=end) == expected


@pytest.mark.parametrize("value", ["last year", "2024-13", "2024-02-30", "24"])
def test_bad_dates_are_rejected(value):
    with pytest.raises(QueryInputError):
        normalize_date(value, end=False)


def test_open_ended_date_range():
    assert build_filter(date_from="2020") == '(date:["2020-01-01" TO *])'
    assert build_filter(date_to="2020-06") == '(date:[* TO "2020-06-30"])'


def test_slashes_are_escaped_outside_quotes_only():
    assert search_text("HIV/AIDS") == r"HIV\/AIDS"
    assert search_text('"HIV/AIDS" AND A/H1N1') == r'"HIV/AIDS" AND A\/H1N1'
    assert search_text(r"already\/escaped") == r"already\/escaped"
    assert search_text("   ") == "__all__"


def test_plain_queries_get_a_literal_retry():
    assert is_plain_query("IL-6 [human")
    assert not is_plain_query("species.name:human")
    assert not is_plain_query("covid AND vaccine")
    assert not is_plain_query('"exact phrase"')
    assert literal_query(r"IL-6 [human A\/H1N1") == r"IL\-6 \[human A\/H1N1"


def test_portal_urls():
    assert portal_record_url("https://p", "sdy 1") == "https://p/resources?id=sdy%201"
    assert (
        portal_search_url("https://p", "a b", '(@type:("Dataset"))', semantic=True)
        == "https://p/search?q=a%20b&filters=%28%40type%3A%28%22Dataset%22%29%29&use_ai_search=true"
    )


def test_count_fields_resolve_to_countable_paths():
    assert resolve_count_field("species", MAPPING)[:2] == ("species.name", "terms")
    assert resolve_count_field("doi", MAPPING)[:2] == ("doi.keyword", "terms")
    assert resolve_count_field("date", MAPPING)[:2] == ("date", "date")
    with pytest.raises(QueryInputError, match="free text"):
        resolve_count_field("author.name", MAPPING)
    with pytest.raises(QueryInputError, match="Did you mean species"):
        resolve_count_field("specie", MAPPING)


def test_filter_fields_resolve_objects_to_name():
    assert resolve_filter_field("infectiousAgent", MAPPING) == "infectiousAgent.name"
    assert resolve_filter_field("_id", MAPPING) == "_id"
    assert resolve_filter_field("anything.goes", None) == "anything.goes"


def test_repository_short_names_resolve_to_exact_names():
    names = [t["term"] for t in load("repository_counts.json")["facets"]["includedInDataCatalog.name"]["terms"]]
    index = repository_aliases(names)
    immport = "Immunology Database and Analysis Portal (ImmPort)"
    geo = "NCBI Gene Expression Omnibus (NCBI GEO)"
    assert resolve_repository("ImmPort", names, index) == immport
    assert resolve_repository("immport", names, index) == immport
    assert resolve_repository("Immunology Database and Analysis Portal", names, index) == immport
    assert resolve_repository("GEO", names, index) == geo
    assert resolve_repository("ncbi geo", names, index) == geo
    assert resolve_repository("zenodo", names, index) == "Zenodo"
    assert resolve_repository(immport, names, index) == immport
    assert resolve_repository("*ImmPort*", names, index) == "*ImmPort*"
    assert resolve_repository("Not A Repository", names, index) == "Not A Repository"


def test_files_only_clause_keeps_geo_samples():
    from nde_mcp.query import FILES_CLAUSE, with_files_clause

    assert with_files_clause("") == FILES_CLAUSE
    combined = with_files_clause('(@type:("Dataset"))')
    assert combined.startswith('(@type:("Dataset")) AND (_exists_:distribution.contentUrl AND NOT includedInDataCatalog.name:(')
    assert combined.endswith('AND NOT (includedInDataCatalog.name:"NCBI Gene Expression Omnibus (NCBI GEO)" AND NOT @type:"Sample"))')


NAMES = [
    "Immunology Database and Analysis Portal (ImmPort)",
    "NCBI Database of Genotypes and Phenotypes (NCBI dbGaP)",
    "NCBI Gene Expression Omnibus (NCBI GEO)",
    "National Omics Data Encyclopedia (NODE)",
    "Human Cell Atlas (HCA)",
    "Zenodo",
]


def test_older_repository_names_resolve():
    from nde_mcp.query import repository_aliases, resolve_repository

    index = repository_aliases(NAMES)
    assert resolve_repository("ImmPort - Bioinformatics For the Future of Immunology", NAMES, index) == NAMES[0]
    assert resolve_repository("The Database of Genotypes and Phenotypes", NAMES, index) == NAMES[1]
    assert resolve_repository("NCBI", NAMES, index) == "NCBI"  # more than one fits
    assert resolve_repository("Lymph node atlas", NAMES, index) == "Lymph node atlas"  # "node" is a word, not NODE


def test_unknown_repository_names_get_suggestions():
    from nde_mcp.query import repository_aliases, suggest_repositories

    index = repository_aliases(NAMES)
    assert suggest_repositories("Zenodoo", NAMES, index)[0] == "Zenodo"


def test_build_filter_excludes_values():
    from nde_mcp.query import build_filter

    assert build_filter(filters={"species.name": "Homo sapiens"}, exclude={"includedInDataCatalog.name": ["Figshare"]}) == (
        '(species.name:("Homo sapiens")) AND (NOT includedInDataCatalog.name:("Figshare"))'
    )
    assert build_filter(exclude={"healthCondition.name": ["lymphoma", "leukemia"]}) == '(NOT healthCondition.name:("lymphoma" OR "leukemia"))'


def test_paper_clause_reads_pmids_and_dois():
    import pytest

    from nde_mcp.query import QueryInputError, paper_clause

    pmid = '(citation.pmid:"29942094" OR citedBy.pmid:"29942094" OR isBasedOn.pmid:"29942094")'
    assert paper_clause("29942094") == pmid
    assert paper_clause("PMID: 29942094") == pmid
    doi = paper_clause("https://doi.org/10.1038/S41591-018-0045-3.")
    assert 'citation.doi:("10.1038/S41591-018-0045-3" OR "10.1038/s41591-018-0045-3")' in doi
    assert 'doi:"10.1038/S41591-018-0045-3"' in doi
    with pytest.raises(QueryInputError):
        paper_clause("a paper about flu")


def test_rank_values_prefers_close_spellings():
    from nde_mcp.query import rank_values

    ranked = rank_values("lung cancer", [("covid-19", 500), ("lung carcinoma", 73), ("lung adenocarcinoma", 20)])
    assert ranked[0] == ("lung carcinoma", 73)
    assert ("covid-19", 500) not in ranked
