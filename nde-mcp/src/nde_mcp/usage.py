"""Usage log: one JSON line per tool call, for counting use and spotting questions that fail.

The server writes it only when NDE_MCP_USAGE_LOG names a file. Each line has the time, the tool,
the calling app (from its User-Agent), the outcome (ok, zero, error or failure), the record count
and how long the call took. Arguments are kept only for calls that found nothing or failed, so
the failing questions can be read back; successful calls are counted without them.

`nde-mcp-usage` summarizes the log, including rotated and gzipped copies.
"""

from __future__ import annotations

import argparse
import datetime
import gzip
import json
import logging
import logging.handlers
import os
import re
import statistics
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

DEFAULT_PATH = "/var/log/nde-mcp/usage.jsonl"
_PRODUCT = re.compile(r"^\s*([^\s/;()]+)(?:/([^\s;()]+))?")


def client_name(headers: Mapping[str, str] | None) -> str | None:
    """The calling app's product name and version from its User-Agent, such as claude-code/2.1.4."""
    if not headers:
        return None
    agent = headers.get("user-agent") or ""
    match = _PRODUCT.match(agent)
    if not match:
        return None
    return f"{match.group(1)}/{match.group(2)}"[:60] if match.group(2) else match.group(1)[:60]


class UsageLog:
    """Appends one JSON line per call. Rotation is left to logrotate: the handler reopens the
    file after it has been moved."""

    def __init__(self, path: str | None) -> None:
        self._logger: logging.Logger | None = None
        if not path:
            return
        try:
            handler = logging.handlers.WatchedFileHandler(path, encoding="utf-8")
        except OSError:
            logging.getLogger("nde_mcp").warning("Usage log %s can't be opened; not logging usage", path, exc_info=True)
            return
        logger = logging.getLogger("nde_mcp.usage")
        logger.setLevel(logging.INFO)
        logger.propagate = False  # never into stderr, the journal or syslog
        handler.setFormatter(logging.Formatter("%(message)s"))
        for old in list(logger.handlers):
            logger.removeHandler(old)
            old.close()
        logger.addHandler(handler)
        self._logger = logger

    @property
    def enabled(self) -> bool:
        return self._logger is not None

    def record(self, **entry: Any) -> None:
        if not self._logger:
            return
        line = {"ts": datetime.datetime.now(datetime.UTC).isoformat(timespec="seconds"), **entry}
        self._logger.info(json.dumps({k: v for k, v in line.items() if v is not None}, default=str, ensure_ascii=False))


def args_for_log(kwargs: Mapping[str, Any], limit: int = 500) -> str:
    """A tool call's arguments as short JSON, without the request context."""
    shown = {k: v for k, v in kwargs.items() if k != "ctx" and v not in (None, "", [], {}, False)}
    text = json.dumps(shown, default=str, ensure_ascii=False, sort_keys=True)
    return text if len(text) <= limit else text[: limit - 1] + "…"


# --------------------------------------------------------------------------- summary


def _log_files(path: Path) -> list[Path]:
    """The log and its rotated copies (usage.jsonl.1, usage.jsonl.2.gz, ...), oldest first."""
    rotated = sorted(path.parent.glob(path.name + ".*"), key=lambda p: int(re.sub(r"\D", "", p.name[len(path.name):]) or 0), reverse=True)
    return [*rotated, path] if path.exists() else rotated


def read_entries(path: Path) -> Iterable[dict[str, Any]]:
    for file in _log_files(path):
        opener = gzip.open if file.suffix == ".gz" else open
        with opener(file, "rt", encoding="utf-8") as handle:
            for line in handle:
                try:
                    yield json.loads(line)
                except ValueError:
                    continue


def summarize(entries: Iterable[dict[str, Any]], since: datetime.datetime | None = None, recent: int = 10) -> str:
    rows = [e for e in entries if not since or str(e.get("ts", "")) >= since.isoformat(timespec="seconds")]
    if not rows:
        return "No tool calls logged" + (f" since {since:%Y-%m-%d}." if since else ".")
    by_tool: dict[str, Counter] = defaultdict(Counter)
    times: dict[str, list[int]] = defaultdict(list)
    for e in rows:
        by_tool[e.get("tool", "?")][e.get("outcome", "?")] += 1
        if isinstance(e.get("ms"), int):
            times[e.get("tool", "?")].append(e["ms"])
    clients = Counter((e.get("client") or "unknown").split("/")[0] for e in rows)
    days = Counter(str(e.get("ts", ""))[:10] for e in rows)
    lines = [f"{len(rows):,} tool calls, {rows[0].get('ts', '?')} to {rows[-1].get('ts', '?')} (UTC)", "", "By tool (calls; found nothing; errors; median ms):"]
    for tool, counts in sorted(by_tool.items(), key=lambda item: -sum(item[1].values())):
        calls = sum(counts.values())
        errors = counts["error"] + counts["failure"]
        median = int(statistics.median(times[tool])) if times[tool] else 0
        lines.append(f"  {tool}: {calls:,}; {counts['zero']:,} ({100 * counts['zero'] / calls:.0f}%); {errors:,}; {median:,}")
    lines += ["", "By app:"] + [f"  {name}: {count:,}" for name, count in clients.most_common(10)]
    lines += ["", "By day:"] + [f"  {day}: {count:,}" for day, count in sorted(days.items())[-14:]]
    failing = [e for e in rows if e.get("outcome") in ("zero", "error", "failure")][-recent:]
    if failing:
        lines += ["", f"Latest {len(failing)} calls that found nothing or failed:"]
        lines += [f"  {e.get('ts', '?')} {e.get('tool', '?')} {e.get('outcome')}: {e.get('args', '')}" for e in failing]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="nde-mcp-usage", description="Summarize the NDE MCP server's usage log.")
    parser.add_argument("path", nargs="?", default=os.environ.get("NDE_MCP_USAGE_LOG", DEFAULT_PATH), help="the usage log (rotated copies are read too)")
    parser.add_argument("--days", type=int, default=None, help="only the last N days")
    args = parser.parse_args(argv)
    since = datetime.datetime.now(datetime.UTC) - datetime.timedelta(days=args.days) if args.days else None
    print(summarize(read_entries(Path(args.path)), since=since))
