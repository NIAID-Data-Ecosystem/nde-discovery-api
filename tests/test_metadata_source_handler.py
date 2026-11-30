import asyncio
import json
import sys
from pathlib import Path
from types import SimpleNamespace


WEB_DIR = Path(__file__).resolve().parents[1] / "nde-web"
sys.path.insert(0, str(WEB_DIR))

import handlers  # noqa: E402


def test_metadata_hides_veupath_collections_after_children_borrow_version(
    monkeypatch,
):
    monkeypatch.setattr(handlers, "_load_source_info", lambda: {
        "veupathdb": {"_id": "veupathdb", "identifier": "veupathdb"},
        "plasmodb": {
            "_id": "plasmodb",
            "identifier": "plasmodb",
            "parentCollection": {"id": "veupathdb"},
            "_mongoCollection": "veupath_collections",
        },
    })
    monkeypatch.setattr(handlers, "_SOURCE_STAT_COUNT_OVERRIDES", {})
    handler = handlers.NDESourceHandler.__new__(handlers.NDESourceHandler)
    handler.calculate_metadata_compatibility_average = lambda source: None
    meta = {"src": {
        "veupathdb": {"version": "2026-10-10T11:00:23Z"},
        "veupath_collections": {
            "version": "2026-10-10T23:00:11Z",
            "stats": {"veupath_collections": 2578},
        },
    }}

    src = asyncio.run(handler.extras(meta))["src"]

    assert set(src) == {"veupathdb", "plasmodb"}
    assert src["plasmodb"]["version"] == "2026-10-10T23:00:11Z"
    assert src["plasmodb"]["sourceInfo"] == {
        "_id": "plasmodb",
        "identifier": "plasmodb",
        "parentCollection": {"id": "veupathdb"},
    }


def test_metadata_keeps_repo_matcher_approval_but_not_mongo_settings(
    monkeypatch,
):
    # The portal's Repository Matcher reads _RepoMatcherApproved from
    # sourceInfo, so only the Mongo ingestion settings stay private.
    monkeypatch.setattr(handlers, "_load_source_info", lambda: {
        "zenodo": {
            "_id": "zenodo",
            "_RepoMatcherApproved": True,
            "_mongoCollection": "zenodo",
            "_mongoFilter": {"source": "zenodo"},
        },
    })
    monkeypatch.setattr(handlers, "_SOURCE_STAT_COUNT_OVERRIDES", {})
    handler = handlers.NDESourceHandler.__new__(handlers.NDESourceHandler)
    handler.calculate_metadata_compatibility_average = lambda source: None

    src = asyncio.run(handler.extras({"src": {"zenodo": {}}}))["src"]

    assert src["zenodo"]["sourceInfo"] == {
        "_id": "zenodo",
        "_RepoMatcherApproved": True,
        "metadata_completeness": None,
    }


def test_repo_matcher_catalog_ids_are_sorted_and_empty_without_the_file(
    tmp_path, monkeypatch,
):
    path = tmp_path / "_repo_matcher_approved_catalogs.json"
    monkeypatch.setattr(handlers, "_REPO_MATCHER_CATALOGS_PATH", str(path))
    monkeypatch.setattr(handlers, "_repo_matcher_catalog_ids_cache", None)
    assert handlers._load_repo_matcher_catalog_ids() == []

    path.write_text(json.dumps({"dde_b2": "Second", "dde_a1": "First"}))
    monkeypatch.setattr(handlers, "_repo_matcher_catalog_ids_cache", None)
    assert handlers._load_repo_matcher_catalog_ids() == ["dde_a1", "dde_b2"]


class _FakeMetadata:
    async def refresh(self, biothing_type):
        return {}

    def get_metadata(self, biothing_type):
        return {"_indices": ["nde_all_test_index"], "src": {}}


def test_plain_metadata_json_keeps_repo_matcher_catalog_ids(monkeypatch):
    # The portal reads the cached plain-JSON response, which drops the index
    # metadata's underscore keys but must keep this one.
    monkeypatch.setattr(handlers, "_load_source_info", lambda: {})
    monkeypatch.setattr(
        handlers, "_load_repo_matcher_catalog_ids",
        lambda: ["dde_9142024b72770a67"],
    )
    monkeypatch.setattr(handlers, "_SOURCE_STAT_COUNT_OVERRIDES", {})
    monkeypatch.setattr(handlers, "_metadata_json_cache", {})
    handler = handlers.NDESourceHandler.__new__(handlers.NDESourceHandler)
    handler.application = SimpleNamespace(
        biothings=SimpleNamespace(config=SimpleNamespace(METADATA_CACHE_TTL_S=0))
    )
    handler.biothing_type = None
    handler.metadata = _FakeMetadata()

    body = json.loads(asyncio.run(handler._metadata_json()))

    assert body == {
        "_RepoMatcherApprovedCatalogIds": ["dde_9142024b72770a67"],
        "src": {},
    }
