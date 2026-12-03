"""ResourceCatalog records carry ODSET's Repository Matcher approval.

These build real queries with NDEQueryBuilder, run them through
NDEESQueryBackend against a fake Elasticsearch client that applies `_source`
filtering the way Elasticsearch does, and format the response with
NDEFormatter.
"""

import asyncio
import sys
import types
from pathlib import Path

import pytest

WEB_DIR = Path(__file__).resolve().parents[1] / "nde-web"
sys.path.insert(0, str(WEB_DIR))

import pipeline  # noqa: E402

APPROVED = "dde_9142024b72770a67"
UNAPPROVED = "dde_11bb8ccc46a23eb7"
DATASET = "zenodo_123"
DOCS = [
    {"_id": APPROVED, "@type": "ResourceCatalog", "name": "TB Portals"},
    {"_id": UNAPPROVED, "@type": "ResourceCatalog", "name": "ALEdb"},
    {"_id": DATASET, "@type": "Dataset", "name": "A dataset"},
]


class _FakeES:
    def __init__(self):
        self.searches = []

    async def search(self, index, **body):
        self.searches.append(body)
        source = body.get("_source") or {}
        includes = source.get("includes") or []
        excludes = source.get("excludes") or []
        hits = []
        for doc in DOCS:
            fields = {
                key: value for key, value in doc.items()
                if key != "_id"
                and (not includes or key in includes)
                and key not in excludes
            }
            hits.append({
                "_index": index, "_id": doc["_id"], "_score": 1.0,
                "_source": fields,
            })
        return {"hits": {"total": len(hits), "max_score": 1.0, "hits": hits}}


@pytest.fixture
def search(monkeypatch):
    # The deployed config.py is not in the repo, and nothing here reads it.
    monkeypatch.setitem(sys.modules, "config", types.ModuleType("config"))
    # The builder reads exclusions.json from nde-web, where the API runs.
    monkeypatch.chdir(WEB_DIR)
    monkeypatch.setattr(
        pipeline, "_repo_matcher_approved_catalog_ids",
        lambda: frozenset({APPROVED}),
    )

    def run(fields=None):
        options = {"size": 10}
        if fields is not None:
            options["_source"] = fields
        query = pipeline.NDEQueryBuilder().build(
            '@type:"ResourceCatalog"', **options)
        es = _FakeES()
        backend = pipeline.NDEESQueryBackend(es, indices={None: "nde"})
        response = asyncio.run(backend.execute(query, **options))
        hits = pipeline.NDEFormatter().transform(response, **options)["hits"]
        return {hit["_id"]: hit for hit in hits}, es.searches[0]["_source"]

    return run


@pytest.mark.parametrize("fields", [None, ["all"]])
def test_full_records_leave_the_approval_out(search, fields):
    # Record pages display full records, and the flag is internal.
    hits, _ = search(fields)

    assert hits[APPROVED]["@type"] == "ResourceCatalog"
    assert not any(
        name in hit
        for hit in hits.values()
        for name in ("_repoMatcherApproved", "_RepoMatcherApproved")
    )


def test_repository_matcher_fields_get_the_approval(search):
    # The portal's matcher asks for the flag alongside @type.
    hits, source = search(["@type", "name", "_repoMatcherApproved"])

    assert source["includes"] == ["@type", "name", "_repoMatcherApproved"]
    assert hits[APPROVED]["@type"] == "ResourceCatalog"
    assert hits[APPROVED]["_repoMatcherApproved"] is True
    # A catalog the sheet doesn't approve is unapproved, not left to the
    # portal's creativeWorkStatus fallback.
    assert hits[UNAPPROVED]["_repoMatcherApproved"] is False
    assert "_repoMatcherApproved" not in hits[DATASET]


def test_all_fields_plus_the_flag_get_it(search):
    hits, _ = search(["all", "_repoMatcherApproved"])

    assert hits[APPROVED]["@type"] == "ResourceCatalog"
    assert hits[APPROVED]["_repoMatcherApproved"] is True
    assert hits[UNAPPROVED]["_repoMatcherApproved"] is False


def test_type_is_fetched_to_decide_the_approval_but_not_returned(search):
    hits, source = search(["name", "_repoMatcherApproved"])

    assert source["includes"] == ["name", "_repoMatcherApproved", "@type"]
    assert hits[APPROVED]["_repoMatcherApproved"] is True
    assert hits[UNAPPROVED]["_repoMatcherApproved"] is False
    assert "_repoMatcherApproved" not in hits[DATASET]
    assert not any("@type" in hit for hit in hits.values())


@pytest.mark.parametrize("fields", [
    ["@type", "name"],
    ["name"],
    ["-_repoMatcherApproved"],
])
def test_fields_without_the_approval_leave_it_out(search, fields):
    hits, source = search(fields)

    assert not any("_repoMatcherApproved" in hit for hit in hits.values())
    # The builder only adds @type when it needs it to decide the approval.
    assert (source.get("includes") or []) == [
        field for field in fields if not field.startswith("-")
    ]



@pytest.mark.parametrize("names", [
    ["_RepoMatcherApproved"],
    ["_repoMatcherApproved", "_RepoMatcherApproved"],
])
def test_the_earlier_name_still_works_until_the_portal_switches(search, names):
    # The production portal asks for _RepoMatcherApproved until its next
    # release.
    hits, _ = search(["@type", "name", *names])

    for name in names:
        assert hits[APPROVED][name] is True
        assert hits[UNAPPROVED][name] is False
        assert name not in hits[DATASET]
    if "_repoMatcherApproved" not in names:
        assert "_repoMatcherApproved" not in hits[APPROVED]

def test_the_committed_catalog_list_is_read():
    pipeline._repo_matcher_approved_catalog_ids.cache_clear()
    try:
        approved = pipeline._repo_matcher_approved_catalog_ids()
    finally:
        pipeline._repo_matcher_approved_catalog_ids.cache_clear()

    assert approved
    assert all(catalog_id.startswith("dde_") for catalog_id in approved)


def test_an_unreadable_catalog_list_approves_no_catalog(monkeypatch, tmp_path):
    monkeypatch.setattr(
        pipeline, "REPO_MATCHER_CATALOGS_PATH", tmp_path / "missing.json")
    pipeline._repo_matcher_approved_catalog_ids.cache_clear()
    try:
        assert pipeline._repo_matcher_approved_catalog_ids() == frozenset()
    finally:
        pipeline._repo_matcher_approved_catalog_ids.cache_clear()
