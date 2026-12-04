"""A search with a "/" inside a word parses instead of failing with a 400.

Lucene reads "/" as the start of a /regex/, so a plain search for HIV/AIDS used
to fail with "Failed to parse query". These tests check the query_string text
that NDEQueryBuilder and AI search send to Elasticsearch.
"""

import asyncio
import json
import sys
import types
from pathlib import Path

import pytest

WEB_DIR = Path(__file__).resolve().parents[1] / "nde-web"
sys.path.insert(0, str(WEB_DIR))

import pipeline  # noqa: E402
from pipeline import escape_stray_slashes  # noqa: E402


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("HIV/AIDS", r"HIV\/AIDS"),
        ("influenza A/H1N1 pdm09", r"influenza A\/H1N1 pdm09"),
        ("doi:10.1234/abc", r"doi:10.1234\/abc"),
        ("a/b/c", r"a\/b\/c"),
        ("(HIV/AIDS OR malaria)", r"(HIV\/AIDS OR malaria)"),
        # A slash that starts a term but is never closed can't be a regex.
        ("HIV /AIDS", r"HIV \/AIDS"),
    ],
)
def test_slashes_inside_words_are_escaped(query, expected):
    assert escape_stray_slashes(query) == expected


@pytest.mark.parametrize(
    "query",
    [
        r"HIV\/AIDS",  # what the portal sends: it escapes "/" itself
        '"HIV/AIDS" AND vaccine',
        "name:/joh?n(ath[oa]n)/",
        "/covid.*/",
        "date:[2020/01/01 TO 2021/01/01]",
        "influenza",
        "",
    ],
)
def test_portal_queries_phrases_ranges_and_regexes_are_unchanged(query):
    assert escape_stray_slashes(query) == query


@pytest.fixture
def runtime_config(monkeypatch):
    # The deployed config.py is not in the repo; stub the settings the builder reads.
    # On main, apply_extras reads exclusions.json from nde-web, where the API runs.
    monkeypatch.chdir(WEB_DIR)
    config = types.ModuleType("config")
    config.AI_SEARCH_VECTOR_FIELD = "ibmGraniteEmbedding"
    monkeypatch.setitem(sys.modules, "config", config)
    return config


def build(q, **options):
    return pipeline.NDEQueryBuilder().build(q, size=10, **options).to_dict()


def query_strings(body):
    """The distinct query_string texts in a search body (apply_extras repeats the query)."""
    found = set()

    def walk(node):
        if isinstance(node, dict):
            if isinstance(node.get("query_string"), dict):
                found.add(node["query_string"]["query"])
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(body["query"])
    return found


def test_plain_search_escapes_query_string_text_only(runtime_config):
    body = build("HIV/AIDS")
    assert query_strings(body) == {r"HIV\/AIDS", r"HIV\/AIDS*"}
    # The exact-match _id and name term queries still use the text as typed.
    assert '"value": "HIV/AIDS"' in json.dumps(body)


def test_fielded_search_is_escaped(runtime_config):
    assert query_strings(build("healthCondition.name:HIV/AIDS")) == {r"healthCondition.name:HIV\/AIDS"}


def test_portal_search_is_unchanged(runtime_config):
    assert query_strings(build(r"HIV\/AIDS")) == {r"HIV\/AIDS", r"HIV\/AIDS*"}


class _FakeES:
    def __init__(self):
        self.searches = []

    async def search(self, index, **body):
        self.searches.append(body)
        return {"hits": {"total": 0, "max_score": None, "hits": []}}


def test_ai_search_fielded_filter_is_escaped(monkeypatch, runtime_config):
    embedder = types.SimpleNamespace(embed_one=lambda text: [0.0] * 768)
    monkeypatch.setattr(
        pipeline.NDEESQueryBackend, "_embedding_client_from_config", staticmethod(lambda: embedder)
    )
    options = {"use_ai_search": True, "size": 10}
    query = pipeline.NDEQueryBuilder().build("healthCondition.name:HIV/AIDS", **options)
    es = _FakeES()
    asyncio.run(pipeline.NDEESQueryBackend(es, indices={None: "nde"}).execute(query, **options))

    knn_filters = es.searches[0]["knn"]["filter"]["bool"]["filter"]
    assert pipeline.NDEESQueryBackend._query_string_filter(r"healthCondition.name:HIV\/AIDS") in knn_filters
