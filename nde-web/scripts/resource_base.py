"""Shared input configuration and parsing for repository curation.

The scripts read the RepoMetaCuration sheet's resource_base tab from a TSV at
the repository root. Running this module downloads the current tab there
through the Google Sheets API:

    python nde-web/scripts/resource_base.py

The sheet is private, so the download needs Google credentials that can view
it: the key of a service account the sheet is shared with, set in
GOOGLE_APPLICATION_CREDENTIALS or passed with --google-credentials.
"""

from __future__ import annotations

import argparse
import csv
import re
import warnings
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
RESOURCE_BASE_TSV = REPO_ROOT / "RepoMetaCuration - resource_base.tsv"
SHEET_ID = "12TFTEWZHQECir2fnjUs8-Oc3qcV2VTlCgGq86Dz7wUc"
RESOURCE_BASE_GID = "349233573"
RESOURCE_BASE_SHEET_URL = (
    f"https://docs.google.com/spreadsheets/d/{SHEET_ID}/edit"
    f"#gid={RESOURCE_BASE_GID}"
)
# Without _RepoMatcherApproved, an older export would mark every source
# unapproved and empty the portal's Repository Matcher.
REQUIRED_COLUMNS = {
    "name", "url", "abstract", "description",
    "_ProdApproved?", "_ResCatProdApproved?", "_RepoMatcherApproved",
}

SHEETS_API = "https://sheets.googleapis.com/v4/spreadsheets"
SHEETS_SCOPES = ("https://www.googleapis.com/auth/spreadsheets.readonly",)
CREDENTIALS_HELP = (
    "Set GOOGLE_APPLICATION_CREDENTIALS, or pass --google-credentials, to the key "
    "of a service account the RepoMetaCuration sheet is shared with."
)


class ResourceBaseDownloadError(RuntimeError):
    """The resource_base tab could not be read through the Sheets API."""


def validate_resource_base_tsv(path: Path) -> None:
    with path.open(newline="", encoding="utf-8-sig") as f:
        header = next(csv.reader(f, delimiter="\t"), [])
    missing = sorted(REQUIRED_COLUMNS.difference(header))
    if missing:
        raise RuntimeError(
            f"{path} is not a current RepoMetaCuration resource_base.tsv "
            f"(missing {', '.join(missing)}). "
            "Download the current tab with: python nde-web/scripts/resource_base.py"
        )


def sheets_session(credentials_file: str | Path | None = None):
    """An authorized requests session for the Sheets API.

    Uses the service-account key at ``credentials_file`` or, without one,
    Google's application default credentials, which read
    GOOGLE_APPLICATION_CREDENTIALS.
    """
    try:
        import google.auth
        from google.auth.exceptions import DefaultCredentialsError
        from google.auth.transport.requests import AuthorizedSession
        from google.oauth2 import service_account
    except ImportError as e:
        raise ResourceBaseDownloadError(
            f"{e}. Install the script requirements: pip install -r nde-web/requirements_scripts.txt"
        ) from e
    try:
        if credentials_file:
            credentials = service_account.Credentials.from_service_account_file(
                str(credentials_file), scopes=SHEETS_SCOPES
            )
        else:
            credentials, _ = google.auth.default(scopes=SHEETS_SCOPES)
    except (OSError, ValueError, DefaultCredentialsError) as e:
        raise ResourceBaseDownloadError(f"No usable Google credentials ({e}). {CREDENTIALS_HELP}") from e
    return AuthorizedSession(credentials)


def _check_response(response) -> None:
    if response.ok:
        return
    try:
        message = response.json().get("error", {}).get("message", "")
    except ValueError:
        message = response.text[:200]
    if "has not been used" in message or "is disabled" in message:
        hint = " Enable the Google Sheets API in the service account's Google Cloud project."
    elif response.status_code in (403, 404):
        hint = " Share the RepoMetaCuration sheet with the service account's email as Viewer."
    else:
        hint = ""
    raise ResourceBaseDownloadError(f"Sheets API error {response.status_code}: {message}{hint}")


def fetch_resource_base_values(session) -> list[list[str]]:
    """The resource_base tab's cells as the sheet displays them, one list per row.

    The tab is found by its gid, so renaming or moving it changes nothing.
    """
    url = f"{SHEETS_API}/{SHEET_ID}"
    response = session.get(url, params={"fields": "sheets.properties.sheetId,sheets.properties.title"}, timeout=60)
    _check_response(response)
    titles = {
        str(sheet["properties"]["sheetId"]): sheet["properties"]["title"] for sheet in response.json().get("sheets", [])
    }
    if RESOURCE_BASE_GID not in titles:
        raise ResourceBaseDownloadError(f"The RepoMetaCuration sheet has no tab with gid {RESOURCE_BASE_GID}.")
    a1_range = "'" + titles[RESOURCE_BASE_GID].replace("'", "''") + "'"
    response = session.get(
        f"{url}/values:batchGet",
        params={"ranges": a1_range, "valueRenderOption": "FORMATTED_VALUE"},
        timeout=120,
    )
    _check_response(response)
    value_ranges = response.json().get("valueRanges", [])
    return value_ranges[0].get("values", []) if value_ranges else []


def _export_cell(value: str) -> str:
    # The sheet's TSV export writes a line break or tab inside a cell as a space.
    return value.replace("\r\n", " ").replace("\n", " ").replace("\r", " ").replace("\t", " ")


def write_resource_base_tsv(values: list[list[str]], path: Path) -> int:
    """Write the tab's cells to ``path`` the way the sheet's own TSV export does.

    That is File > Download > Tab-separated values: every row padded to the
    widest row, tabs between cells, nothing quoted, line breaks and tabs inside
    a cell written as spaces, and CRLF between rows. The scripts therefore read
    exactly what they read from a downloaded TSV. A tab missing required
    columns raises and leaves the current file alone. Returns the number of
    nonblank data rows.
    """
    width = max((len(row) for row in values), default=0)
    rows = [[_export_cell(str(cell)) for cell in row] + [""] * (width - len(row)) for row in values]
    missing = sorted(REQUIRED_COLUMNS.difference(rows[0] if rows else []))
    if missing:
        raise ResourceBaseDownloadError(f"The resource_base tab has no {', '.join(missing)} column.")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    with tmp.open("w", newline="", encoding="utf-8") as f:
        f.write("\r\n".join("\t".join(row) for row in rows))
    tmp.replace(path)
    return sum(1 for row in rows[1:] if any(cell.strip() for cell in row))


def download_resource_base_tsv(
    path: Path = RESOURCE_BASE_TSV,
    credentials_file: str | Path | None = None,
) -> int:
    """Download the resource_base tab to ``path``, and return its nonblank row count."""
    return write_resource_base_tsv(fetch_resource_base_values(sheets_session(credentials_file)), path)


def load_resource_base_rows(path: Path) -> list[dict[str, str]]:
    validate_resource_base_tsv(path)
    rows = []
    with path.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f, delimiter="\t")
        for row in reader:
            if None in row or None in row.values():
                warnings.warn(
                    f"{path.name}: skipping malformed row ending at line "
                    f"{reader.line_num}: column count does not match the header.",
                    stacklevel=2,
                )
                continue
            if any(value.strip() for value in row.values()):
                rows.append(row)
    return rows


def split_alternate_names(value: str) -> list[str]:
    # Pipes separate the new export's aliases, including names with commas.
    # Older exports used commas or semicolons instead.
    separator = r"\|" if "|" in value else r"[,;]"
    return [
        item.strip(" []\"'")
        for item in re.split(separator, value)
        if item.strip(" []\"'")
    ]


def source_identifier(value: str) -> str:
    # The last pipe-separated value is the sheet's source key. A cell
    # without a pipe holds only a URL or name, so it has no key.
    return value.rsplit("|", 1)[-1].strip() if "|" in value else ""


def row_source_candidates(row: dict[str, str]) -> list[str]:
    candidates = [row.get("name", "")]
    candidates.extend(row.get("identifier", "").split("|"))
    candidates.extend(split_alternate_names(row.get("alternateName", "")))
    return [candidate.strip() for candidate in candidates if candidate.strip()]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Download the RepoMetaCuration resource_base tab as TSV through the Google Sheets API."
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=RESOURCE_BASE_TSV,
        help="Where to write the TSV; a relative path is taken from the repository root.",
    )
    parser.add_argument(
        "--google-credentials",
        help="Service-account key JSON. Defaults to GOOGLE_APPLICATION_CREDENTIALS.",
    )
    args = parser.parse_args(argv)
    output = args.output if args.output.is_absolute() else REPO_ROOT / args.output
    try:
        count = download_resource_base_tsv(output, args.google_credentials)
    except ResourceBaseDownloadError as e:
        raise SystemExit(f"Could not download the resource_base tab: {e}")
    print(f"Wrote {count} resource_base rows to {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
