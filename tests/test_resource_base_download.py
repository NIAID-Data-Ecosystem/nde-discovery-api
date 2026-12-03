import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "nde-web" / "scripts"
sys.path.insert(0, str(SCRIPTS_DIR))

import bootstrap_source_metadata as bootstrap  # noqa: E402
import resource_base  # noqa: E402

HEADER = [
    "name",
    "url",
    "abstract",
    "description",
    "_ProdApproved?",
    "_ResCatProdApproved?",
    "_RepoMatcherApproved",
    "identifier",
]
VALUES = [HEADER, ["Repo A", "https://a.org", "", "", "TRUE", "FALSE", "TRUE", "https://a.org | repo_a"]]


class FakeResponse:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status_code = status
        self.ok = status < 400
        self.text = str(payload)

    def json(self):
        return self._payload


class FakeSession:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, params))
        return self.responses.pop(0)


def test_written_tsv_matches_the_sheet_export(tmp_path):
    values = [
        HEADER,
        ["Repo A", "https://a.org", "Line one\nline two", "", "TRUE", "FALSE", "TRUE", "https://a.org | repo_a"],
        [],
        ["Repo B", "https://b.org"],
    ]
    path = tmp_path / "resource_base.tsv"

    assert resource_base.write_resource_base_tsv(values, path) == 2

    raw = path.read_bytes()
    lines = raw.split(b"\r\n")
    assert len(lines) == 4 and not raw.endswith(b"\r\n")
    assert lines[1].split(b"\t")[2] == b"Line one line two"
    assert lines[2] == b"\t" * (len(HEADER) - 1)
    rows = resource_base.load_resource_base_rows(path)
    assert [row["name"] for row in rows] == ["Repo A", "Repo B"]
    assert rows[1]["identifier"] == ""


def test_tab_without_required_columns_keeps_the_current_file(tmp_path):
    path = tmp_path / "resource_base.tsv"
    path.write_text("an older download")

    with pytest.raises(resource_base.ResourceBaseDownloadError, match="_RepoMatcherApproved"):
        resource_base.write_resource_base_tsv([HEADER[:6], ["Repo A"]], path)

    assert path.read_text() == "an older download"


def test_tab_is_found_by_gid():
    session = FakeSession(
        FakeResponse(
            {
                "sheets": [
                    {"properties": {"sheetId": 0, "title": "funding"}},
                    {"properties": {"sheetId": int(resource_base.RESOURCE_BASE_GID), "title": "Owner's resource base"}},
                ]
            }
        ),
        FakeResponse({"valueRanges": [{"values": VALUES}]}),
    )

    assert resource_base.fetch_resource_base_values(session) == VALUES
    url, params = session.calls[1]
    assert url == f"{resource_base.SHEETS_API}/{resource_base.SHEET_ID}/values:batchGet"
    assert params["ranges"] == "'Owner''s resource base'"


def test_missing_tab_and_unshared_sheet_are_explained():
    session = FakeSession(FakeResponse({"sheets": [{"properties": {"sheetId": 0, "title": "funding"}}]}))
    with pytest.raises(resource_base.ResourceBaseDownloadError, match=resource_base.RESOURCE_BASE_GID):
        resource_base.fetch_resource_base_values(session)

    session = FakeSession(FakeResponse({"error": {"message": "The caller does not have permission"}}, status=403))
    with pytest.raises(resource_base.ResourceBaseDownloadError, match="Share the RepoMetaCuration sheet"):
        resource_base.fetch_resource_base_values(session)


def bootstrap_args(**overrides):
    args = {"skip_download": False, "dry_run": False, "google_credentials": None}
    args.update(overrides)
    return SimpleNamespace(**args)


def fake_download(path, credentials_file=None):
    return resource_base.write_resource_base_tsv(VALUES, path)


def test_bootstrap_downloads_the_tab(tmp_path, monkeypatch):
    monkeypatch.setattr(bootstrap, "download_resource_base_tsv", fake_download)
    path = tmp_path / "resource_base.tsv"

    rows = bootstrap.prepare_resource_base_tsv(bootstrap_args(), path, require_for_new_source=True)

    assert [row["name"] for row in rows] == ["Repo A"]
    assert path.exists()


def test_bootstrap_dry_run_leaves_the_local_tsv_alone(tmp_path, monkeypatch):
    monkeypatch.setattr(bootstrap, "download_resource_base_tsv", fake_download)
    path = tmp_path / "resource_base.tsv"

    rows = bootstrap.prepare_resource_base_tsv(bootstrap_args(dry_run=True), path, require_for_new_source=True)

    assert [row["name"] for row in rows] == ["Repo A"]
    assert not path.exists()


def test_bootstrap_stops_instead_of_using_an_older_tsv(tmp_path, monkeypatch):
    def failing_download(path, credentials_file=None):
        raise resource_base.ResourceBaseDownloadError("No usable Google credentials")

    monkeypatch.setattr(bootstrap, "download_resource_base_tsv", failing_download)
    path = tmp_path / "resource_base.tsv"
    path.write_text("an older download")

    with pytest.raises(SystemExit, match="--skip-download"):
        bootstrap.prepare_resource_base_tsv(bootstrap_args(), path, require_for_new_source=False)
    assert path.read_text() == "an older download"


def test_skip_download_reads_the_local_tsv(tmp_path, monkeypatch):
    def unexpected_download(path, credentials_file=None):
        raise AssertionError("downloaded despite --skip-download")

    monkeypatch.setattr(bootstrap, "download_resource_base_tsv", unexpected_download)
    path = tmp_path / "resource_base.tsv"
    resource_base.write_resource_base_tsv(VALUES, path)

    rows = bootstrap.prepare_resource_base_tsv(bootstrap_args(skip_download=True), path, require_for_new_source=True)

    assert [row["name"] for row in rows] == ["Repo A"]
