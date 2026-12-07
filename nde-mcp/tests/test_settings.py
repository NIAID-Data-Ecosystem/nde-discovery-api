from nde_mcp.api import Settings


def test_the_server_only_talks_to_production(monkeypatch):
    monkeypatch.setenv("NDE_API_URL", "https://example.org/v1")
    monkeypatch.setenv("NDE_PORTAL_URL", "https://example.org")
    settings = Settings.from_env()
    assert settings.api_url == "https://api.data.niaid.nih.gov/v1"
    assert settings.portal_url == "https://data.niaid.nih.gov"
