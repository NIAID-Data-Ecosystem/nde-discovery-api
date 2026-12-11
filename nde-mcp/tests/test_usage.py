import gzip
import json

from nde_mcp.usage import client_name, read_entries, summarize


def test_client_names_come_from_the_user_agent():
    assert client_name({"user-agent": "claude-code/2.1.4 (external, cli)"}) == "claude-code/2.1.4"
    assert client_name({"user-agent": "Claude-User"}) == "Claude-User"
    assert client_name({}) is None and client_name(None) is None


def test_summary_counts_tools_apps_and_failures(tmp_path):
    path = tmp_path / "usage.jsonl"
    old = [{"ts": "2026-12-01T10:00:00+00:00", "tool": "search_resources", "outcome": "ok", "total": 5, "ms": 120, "client": "claude-code/2.1.4"}]
    new = [
        {"ts": "2026-12-02T10:00:00+00:00", "tool": "search_resources", "outcome": "zero", "total": 0, "ms": 300, "client": "Claude-User", "args": '{"query": "zzz"}'},
        {"ts": "2026-12-02T11:00:00+00:00", "tool": "get_resource", "outcome": "error", "ms": 50, "client": "Claude-User", "args": '{"id": "nope"}'},
    ]
    with gzip.open(tmp_path / "usage.jsonl.1.gz", "wt") as handle:
        handle.write("\n".join(json.dumps(e) for e in old) + "\n")
    path.write_text("\n".join(json.dumps(e) for e in new) + "\nnot json\n")
    entries = list(read_entries(path))
    assert [e["ts"][:10] for e in entries] == ["2026-12-01", "2026-12-02", "2026-12-02"]  # rotated copy first
    text = summarize(entries)
    assert text.startswith("3 tool calls")
    assert "search_resources: 2; 1 (50%); 0; 210" in text
    assert "get_resource: 1; 0 (0%); 1; 50" in text
    assert "Claude-User: 2" in text and "claude-code: 1" in text
    assert '{"query": "zzz"}' in text and '{"id": "nope"}' in text
