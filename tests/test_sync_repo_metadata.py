import csv
import json
import sys
from pathlib import Path

import pytest


SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "nde-web" / "scripts"
sys.path.insert(0, str(SCRIPTS_DIR))

import resource_base  # noqa: E402
import sync_repo_metadata as sync_module  # noqa: E402


def write_tsv(path, rows):
    fields = list(sync_module.RESOURCE_BASE_COLUMNS) + [
        "_ProdApproved?", "_ResCatProdApproved?", "_RepoMatcherApproved",
    ]
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fields, delimiter="\t")
        writer.writeheader()
        writer.writerows({
            "_ProdApproved?": "TRUE", "_ResCatProdApproved?": "FALSE", **row,
        } for row in rows)


@pytest.fixture
def metadata_checkout(tmp_path, monkeypatch):
    metadata_dir = tmp_path / "nde-web" / "repo_metadata"
    metadata_dir.mkdir(parents=True)
    handlers = tmp_path / "handlers.py"
    handlers.write_text("source_info = {}\n")
    monkeypatch.setattr(sync_module, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(sync_module, "REPO_METADATA_DIR", metadata_dir)
    monkeypatch.setattr(sync_module, "HANDLERS_PY", handlers)
    monkeypatch.setattr(sync_module, "PRIORITY_TSV", tmp_path / "missing-priority.tsv")
    return metadata_dir


def test_sync_refreshes_descriptive_fields_and_preserves_ingestion_settings(
    tmp_path, metadata_checkout, monkeypatch
):
    original = {
        "_id": "example",
        "name": "Old repository name",
        "identifier": "Old identifier",
        "url": "https://old.example.org/",
        "abstract": "Old abstract",
        "description": "Old description",
        "conditionsOfAccess": "Open",
        "genre": ["Generalist"],
        "hasAPI": True,
        "isAccessibleForFree": True,
        "license": "Existing license",
        "schedule": "Weekly",
        "schema": {"title": "name"},
        "parentCollection": {"id": "parent"},
        "_mongoCollection": "shared_collection",
        "_mongoFilter": {"source": "example"},
    }
    path = metadata_checkout / "example.json"
    path.write_text(json.dumps(original))
    tsv = tmp_path / "custom.tsv"
    write_tsv(tsv, [{
        "name": "New repository name",
        "identifier": "https://new.example.org/ | example",
        "alternateName": "New, expanded name | EX",
        "url": "https://new.example.org/",
        "abstract": "New abstract",
        "description": "New description",
        "conditionsOfAccess": "Closed",
        "genre": "IID; Omics",
        "hasAPI": "FALSE",
        "isAccessibleForFree": "FALSE",
        "collectionType": "Portal | Data Repository",
        "_RepoMatcherApproved": "TRUE",
    }])
    # A custom input must win over both the default path and older priority data.
    monkeypatch.setattr(sync_module, "RESOURCE_BASE_TSV", tmp_path / "absent.tsv")
    monkeypatch.setattr(sync_module, "load_priority_sheet_by_key", lambda: {
        "example": {"alternateName": ["Old alias"], "collectionType": "Old type"}
    })

    assert sync_module.main(["--resource-base-tsv", "custom.tsv", "--dry-run"]) == 0
    assert json.loads(path.read_text()) == original
    assert sync_module.main(["--resource-base-tsv", "custom.tsv"]) == 0
    updated = json.loads(path.read_text())
    # The portal uses this exact value for includedInDataCatalog.name searches.
    assert updated["name"] == "Old repository name"
    assert updated["identifier"] == "example"
    assert updated["alternateName"] == ["New, expanded name", "EX"]
    assert updated["url"] == "https://new.example.org/"
    assert updated["abstract"] == "New abstract"
    assert updated["description"] == "New description"
    assert updated["conditionsOfAccess"] == "Closed"
    assert updated["genre"] == ["IID", "Omics"]
    assert updated["hasAPI"] is False
    assert updated["isAccessibleForFree"] is False
    assert updated["collectionType"] == ["Portal", "Data Repository"]
    assert updated["_RepoMatcherApproved"] is True
    for field in (
        "_id", "license", "schedule", "schema", "parentCollection",
        "_mongoCollection", "_mongoFilter",
    ):
        assert updated[field] == original[field]
    assert sync_module.write(sync_module.build(tsv)) == []


@pytest.mark.parametrize("cell, identifier", [
    ("new alias | source_key", "source_key"),
    ("https://zenodo.org/ | Zenodo | zenodo", "zenodo"),
    ("https://actgnetwork.org/ |actg", "actg"),
    ("http://immuneexpresso.org", ""),
    ("", ""),
])
def test_resource_base_record_uses_last_pipe_value_and_excludes_search_name(
    cell, identifier
):
    record = sync_module.resource_base_record({
        "name": "Updated name",
        "identifier": cell,
    })

    assert record == {"identifier": identifier}


@pytest.mark.parametrize("cell, expected", [
    (
        "Portal | Dataset Repository | Inference Repository",
        ["Portal", "Dataset Repository"],
    ),
    ("Portal, Dataset Repository", ["Portal", "Dataset Repository"]),
    # A cell with only staging-only types keeps the existing value, like a blank.
    ("Inference Repository", None),
])
def test_resource_base_record_omits_staging_only_collection_types(cell, expected):
    record = sync_module.resource_base_record({"collectionType": cell})
    assert record.get("collectionType") == expected


def test_prod_approval_preserves_unapproved_sources_and_catalog_links(
    tmp_path, metadata_checkout
):
    originals = {
        "unapproved": {
            "_id": "unapproved", "name": "Live source", "identifier": "Live name",
            "url": "https://live.example.org", "schema": {},
        },
        "approved": {
            "_id": "approved", "name": "Old approved name",
            "identifier": "Indexed name", "url": "https://approved.example.org",
            "sameAs": "https://data.niaid.nih.gov/resources?id=dde_old",
            "schema": {},
        },
        "catalog_approved": {
            "_id": "catalog_approved", "name": "Old catalog name",
            "identifier": "Catalog indexed name",
            "url": "https://catalog.example.org", "schema": {},
        },
    }
    for key, data in originals.items():
        (metadata_checkout / f"{key}.json").write_text(json.dumps(data))
    tsv = tmp_path / "curation.tsv"
    write_tsv(tsv, [
        {
            "name": "New live source", "url": "https://live.example.org",
            "_ProdApproved?": "FALSE", "_ResCatProdApproved?": "TRUE",
            "sameAs": "https://data.niaid.nih.gov/resources?id=dde_unapproved",
        },
        {
            "name": "New approved name", "url": "https://approved.example.org",
            "identifier": "https://approved.example.org | approved",
            "sameAs": "https://data.niaid.nih.gov/resources?id=dde_unapproved",
        },
        {
            "name": "New catalog name", "url": "https://catalog.example.org",
            "_ResCatProdApproved?": "TRUE",
            "sameAs": "https://data.niaid.nih.gov/resources?id=dde_approved",
        },
    ])

    built = sync_module.build(tsv)
    # Only ODSET's matcher approval updates without _ProdApproved?.
    assert built["unapproved"] == {
        **originals["unapproved"], "_RepoMatcherApproved": False,
    }
    assert built["approved"]["name"] == "Old approved name"
    assert built["approved"]["identifier"] == "approved"
    assert "sameAs" not in built["approved"]
    assert built["catalog_approved"]["sameAs"].endswith("dde_approved")


@pytest.mark.parametrize("prod_approved", ["TRUE", "FALSE", "IGNORE"])
@pytest.mark.parametrize("cell, approved", [
    ("TRUE", True),
    ("FALSE", False),
    # A blank or unrecognized cell withdraws an earlier approval.
    ("", False),
    ("IGNORE", False),
])
def test_repo_matcher_approval_follows_sheet_whatever_prod_approval(
    tmp_path, metadata_checkout, prod_approved, cell, approved
):
    original = {
        "_id": "example", "name": "Example", "url": "https://example.org",
        "schema": {}, "_RepoMatcherApproved": not approved,
    }
    (metadata_checkout / "example.json").write_text(json.dumps(original))
    tsv = tmp_path / "curation.tsv"
    write_tsv(tsv, [{
        "name": "Example", "url": "https://example.org",
        "_ProdApproved?": prod_approved, "_RepoMatcherApproved": cell,
    }])

    built = sync_module.build(tsv)["example"]

    assert built["_RepoMatcherApproved"] is approved


def test_repo_matcher_catalogs_list_approved_dde_links():
    rows = [
        {"name": "TB Portals", "_RepoMatcherApproved": "TRUE",
         "sameAs": "https://data.niaid.nih.gov/resources?id=dde_9142024b72770a67"},
        {"name": "Unapproved", "_RepoMatcherApproved": "FALSE",
         "sameAs": "https://data.niaid.nih.gov/resources?id=dde_aaaa"},
        {"name": "Blank", "_RepoMatcherApproved": "",
         "sameAs": "https://data.niaid.nih.gov/resources?id=dde_bbbb"},
        {"name": "Not a DDE ID", "_RepoMatcherApproved": "TRUE",
         "sameAs": "https://data.niaid.nih.gov/resources?id=other"},
        {"name": "No link", "_RepoMatcherApproved": "TRUE"},
    ]

    assert sync_module.repo_matcher_catalogs(rows) == {
        "dde_9142024b72770a67": "TB Portals",
    }


def test_repo_matcher_catalogs_reject_rows_that_disagree():
    link = "https://data.niaid.nih.gov/resources?id=dde_aaaa"
    rows = [
        {"name": "First", "_RepoMatcherApproved": "TRUE", "sameAs": link},
        {"name": "Second", "_RepoMatcherApproved": "FALSE", "sameAs": link},
    ]

    with pytest.raises(RuntimeError, match="disagree"):
        sync_module.repo_matcher_catalogs(rows)


def test_sync_writes_repo_matcher_catalogs_except_on_dry_run(
    tmp_path, metadata_checkout
):
    (metadata_checkout / "example.json").write_text(json.dumps({
        "_id": "example", "name": "Example", "url": "https://example.org",
    }))
    write_tsv(tmp_path / "curation.tsv", [
        {"name": "Example", "url": "https://example.org"},
        {
            "name": "TB Portals", "url": "https://tbportals.niaid.nih.gov",
            "_RepoMatcherApproved": "TRUE",
            "sameAs": "https://data.niaid.nih.gov/resources?id=dde_9142024b72770a67",
        },
    ])
    path = metadata_checkout / sync_module.REPO_MATCHER_CATALOGS_FILE
    # Bootstrapping one source refreshes the catalog list too.
    args = ["--resource-base-tsv", "curation.tsv", "--source", "example"]

    assert sync_module.main([*args, "--dry-run"]) == 0
    assert not path.exists()
    assert sync_module.main(args) == 0
    assert json.loads(path.read_text()) == {"dde_9142024b72770a67": "TB Portals"}
    assert set(sync_module.load_existing_repo_jsons()) == {"example"}


@pytest.mark.parametrize("prod_approved", ["TRUE", "FALSE", "IGNORE"])
def test_repo_matcher_catalogs_ignore_prod_approval(prod_approved):
    # Like the source flag, ODSET's approval doesn't wait for _ProdApproved?.
    # Production serves only its approved catalogs, so others go unused.
    rows = [{
        "name": "TB Portals", "_RepoMatcherApproved": "TRUE",
        "_ProdApproved?": prod_approved, "_ResCatProdApproved?": "FALSE",
        "sameAs": "https://data.niaid.nih.gov/resources?id=dde_9142024b72770a67",
    }]

    assert sync_module.repo_matcher_catalogs(rows) == {
        "dde_9142024b72770a67": "TB Portals",
    }


def test_shared_url_and_identifiers_do_not_collapse_veupath_sources():
    collections = {
        "name": "VEuPath Collections",
        "url": "https://veupathdb.org/",
        "identifier": "VEuPathDB | veupathdb",
    }
    database = {
        "name": "Eukaryotic Pathogen, Vector and Host Informatics Resource (VEuPathDB)",
        "url": "https://veupathdb.org/",
        "identifier": "VEuPathDB | veupathdb",
        "alternateName": "VEuPathDB | Eukaryotic Pathogen, Vector and Host Informatics Resource",
    }
    rows = [collections, database]
    for key, data, expected in (
        ("veupath_collections", {"name": "VEuPath Collections"}, collections),
        ("veupathdb", {"name": "VEuPathDB"}, database),
    ):
        data.update(identifier="VEuPathDB", url="https://veupathdb.org/veupathdb/app/")
        assert sync_module.find_resource_base_row(rows, key, data) is expected
        refreshed = {**data, **sync_module.resource_base_record(expected)}
        assert sync_module.find_resource_base_row(rows, key, refreshed) is expected


@pytest.mark.parametrize("data", [
    {"url": "http://example.org/"},
    {"sameAs": "https://catalog.org/resource/1"},
    {"identifier": "EX"},
    {"alternateName": ["EX"]},
])
def test_match_falls_back_to_existing_url_catalog_link_or_identifier(data):
    row = {
        "name": "Example repository",
        "url": "https://example.org",
        "sameAs": "https://catalog.org/resource/1",
        "identifier": "https://example.org/ | EX",
    }
    assert sync_module.find_resource_base_row([row], "legacy_key", data) is row


def test_unmatched_and_ambiguous_sources_stay_unchanged(
    tmp_path, metadata_checkout
):
    originals = {
        "absent": {"_id": "absent", "name": "Absent source"},
        "shared": {"_id": "shared", "url": "https://shared.org"},
    }
    for key, data in originals.items():
        (metadata_checkout / f"{key}.json").write_text(json.dumps(data))
    tsv = tmp_path / "curation.tsv"
    write_tsv(tsv, [
        {"name": "First repo", "url": "https://shared.org"},
        {"name": "Second repo", "url": "https://shared.org"},
        {"name": "Unregistered repo", "url": "https://new.org"},
    ])
    with pytest.warns(UserWarning) as warnings:
        assert sync_module.build(tsv) == originals
    assert len(warnings) == 2


def test_reader_skips_broken_rows_but_accepts_quoted_multiline_cells(tmp_path):
    path = tmp_path / "curation.tsv"
    write_tsv(path, [{
        "name": "Example",
        "url": "https://example.org",
        "description": "First paragraph.\nSecond paragraph.",
    }])
    with path.open("a") as f:
        f.write("Broken\thttps://broken.org\n")
    with pytest.warns(UserWarning, match="skipping malformed row"):
        rows = resource_base.load_resource_base_rows(path)
    assert len(rows) == 1
    assert rows[0]["description"] == "First paragraph.\nSecond paragraph."


@pytest.mark.parametrize("header", [
    "name\turl",
    # An export from before the _RepoMatcherApproved column existed.
    "\t".join(sorted(resource_base.REQUIRED_COLUMNS - {"_RepoMatcherApproved"})),
])
def test_invalid_export_fails_before_writing(tmp_path, metadata_checkout, header):
    path = metadata_checkout / "example.json"
    path.write_text('{"_id": "example"}\n')
    tsv = tmp_path / "wrong-tab.tsv"
    tsv.write_text(f"{header}\nExample\thttps://example.org\n")
    with pytest.raises(SystemExit) as exc:
        sync_module.main(["--resource-base-tsv", str(tsv)])
    assert exc.value.code == 2
    assert path.read_text() == '{"_id": "example"}\n'
