import pytest

from nde_mcp.api import NDEClient, Settings
from nde_mcp.server import build_server, main

from .conftest import SETTINGS


def test_the_server_only_talks_to_production(monkeypatch):
    monkeypatch.setenv("NDE_API_URL", "https://example.org/v1")
    monkeypatch.setenv("NDE_PORTAL_URL", "https://example.org")
    settings = Settings.from_env()
    assert settings.api_url == "https://api.data.niaid.nih.gov/v1"
    assert settings.portal_url == "https://data.niaid.nih.gov"


def test_log_level_reaches_the_http_server():
    server = build_server(SETTINGS, NDEClient(SETTINGS), log_level="WARNING")
    assert server.settings.log_level == "WARNING"


def test_unknown_log_levels_are_refused(monkeypatch):
    monkeypatch.setenv("LOG_LEVEL", "chatty")
    with pytest.raises(SystemExit):
        main(["--http"])
