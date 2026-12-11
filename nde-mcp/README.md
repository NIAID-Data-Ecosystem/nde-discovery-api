# nde-mcp

An [MCP](https://modelcontextprotocol.io) server for the NIAID Data Ecosystem (NDE) Discovery API.
Claude and other MCP clients can use it to search NDE records, read whole records, count records by
field, and list repositories. It only reads data: it calls the public production API
(`https://api.data.niaid.nih.gov/v1`) and needs no credentials.

## Use it in Claude Code

You need [uv](https://docs.astral.sh/uv/).

```bash
claude mcp add nde -- uv run --directory /path/to/nde-discovery-api/nde-mcp nde-mcp
```

Start a new session and the tools appear as `mcp__nde__*`. Remove it with `claude mcp remove nde`.

For Claude Desktop, add this to `claude_desktop_config.json`:

```json
{
  "mcpServers": {
    "nde": {
      "command": "uv",
      "args": ["run", "--directory", "/path/to/nde-discovery-api/nde-mcp", "nde-mcp"]
    }
  }
}
```

## Tools

| Tool | What it answers | API call |
|---|---|---|
| `search_resources` | Find records by keyword, Lucene query, or meaning (`semantic`), with filters, `exclude`, types, dates, sort and paging, or by `paper` (a PMID or DOI). Each result says whether it links straight to files; `files_only` keeps only those | `/v1/query` with `fields`, `extra_filter` and optionally `use_ai_search` |
| `get_resource` | One record's full metadata, or only the `fields` you name; or up to 20 records at once, as summaries unless `fields` says otherwise | `/v1/query?q=_id:"<id>"`, the same call the portal makes |
| `count_by_field` | "How many" questions: counts by repository, pathogen, species, year and so on, and the exact values to use in filters. It takes the same filters, `exclude`, `paper` and `files_only` as search | `/v1/query?size=0&facets=…&hist=…` |
| `list_repositories` | Which sources NDE harvests, how many records each has, and when each was harvested | catalog facet plus `/v1/metadata` (cached) |
| `find_fields` | Field paths, and how each one matches | `/v1/metadata/fields` (cached) |

Each tool returns compact text written for a model to read. The server also sends instructions
that tell clients how the tools fit together.

It also offers four starter prompts, which clients show as ready-made requests (Claude Code as
`/mcp__nde__<name>`): `get_started`, `find_datasets` (a topic), `get_the_data` (a record) and
`size_up_topic` (a topic).

A search or count that finds nothing says why: which filter value no record has, with the closest
real values, or that the values exist but not in that combination. A repository name that matches
none stops the call with the closest names, instead of returning nothing.

## Configuration

The server always uses the production API and portal; there is no setting to point it elsewhere.

| Variable | Default | |
|---|---|---|
| `NDE_API_TIMEOUT` | `45` | seconds per API request |
| `NDE_CACHE_TTL` | `3600` | seconds to keep the field mapping, repository counts and condensed `/v1/metadata` |
| `LOG_LEVEL` | `INFO` | also the HTTP server's; `WARNING` drops its line per request |
| `NDE_MCP_ALLOWED_HOSTS` | (unset) | HTTP mode only: comma-separated `Host` values to accept, such as `api.data.niaid.nih.gov` |
| `NDE_MCP_ALLOWED_ORIGINS` | (unset) | HTTP mode only: comma-separated `Origin` values to accept. Requests without an `Origin` header, which most non-browser clients send, are always accepted |
| `NDE_MCP_USAGE_LOG` | (unset) | a file to append one JSON line per tool call to; see [Usage log](#usage-log) |

Each request to the API has the User-Agent `nde-mcp/<version>`, so the API's logs show which
traffic came from this server.

## Hosting it

```bash
uv run nde-mcp --http --host 0.0.0.0 --port 8000   # MCP at /mcp, health check at /health
```

HTTP mode is stateless and answers in plain JSON, so any number of copies can sit behind a load
balancer. To run it in a container:

```bash
docker build -t nde-mcp .
docker run -p 8000:8000 -e NDE_MCP_ALLOWED_HOSTS=mcp.example.org nde-mcp
```

The image runs as a non-root user and needs about 60 MB of memory. `/health` answers for any
`Host` header, so load balancer health checks work while `/mcp` stays limited to the allowed hosts.

- Run it as its own small service, not inside the API process: the API runs on Tornado, and the MCP
  SDK serves an ASGI app.
- Set `NDE_MCP_ALLOWED_HOSTS` to the public hostname. Without it, the SDK protects only localhost
  binds against DNS rebinding.
- claude.ai custom connectors call from Anthropic's cloud, so the URL must be public. No
  authentication is needed for public, read-only data.
- Rate limit at the proxy or load balancer. An agent often makes 5–15 calls per question.

### Usage log

With `NDE_MCP_USAGE_LOG` set, the server appends one JSON line per tool call: the time, the tool,
the calling app (from its User-Agent), the outcome (`ok`, `zero` for no results, `error` for a
refused call, `failure` for a crash), the record count and the time taken. Arguments are kept only
for calls that found nothing or failed, so failing questions can be read back. The log never goes
to stderr, so it stays out of journald and syslog. Rotate it with logrotate (the server reopens
the file after a move); under systemd, `LogsDirectory=nde-mcp` gives the service a writable
`/var/log/nde-mcp`.

```bash
nde-mcp-usage /var/log/nde-mcp/usage.jsonl --days 7   # calls per tool, per app, per day, and the latest failures
```

## Development

```bash
uv sync
uv run pytest   # offline: the tests use trimmed copies of API responses from tests/fixtures
```

The code is split into `api.py` (HTTP client and caches), `query.py` (filters, escaping, links),
`render.py` (text output) and `server.py` (the tools and the entry point). It uses the official
`mcp` Python SDK, v2 (`MCPServer`).

## Design notes

These come from the API and from running test questions through Claude with only this server
connected.

- **Size is the main constraint.** A full record is 1–116 KB of JSON-LD, and 10 full search hits
  come to about 43k tokens. The tools ask the API for only the fields they show, so 10 hits come to
  about 1–2.5k tokens and a full record to about 1–10k (cut off at 40k characters). `/v1/metadata`
  is about 3 MB, so the server condenses it and caches the result.
- **Filters on most annotation fields ignore case.** The pathogen, species, disease, technique,
  funder and topic fields are keyword fields with a lowercase normalizer: a value has to match the
  whole stored value, but in any case. Their facet values come back in lowercase.
  `includedInDataCatalog.name` is case-sensitive and its names are long, such as "Immunology
  Database and Analysis Portal (ImmPort)". In testing, the model's first try with "ImmPort" found
  nothing, so the server now maps short names to the exact ones and says so in its output.
- **Slashes in queries.** Lucene reads `/` as the start of a regular expression, so a plain search
  for `HIV/AIDS` used to return a 400. The API escapes these slashes itself since 2026-12-04. The
  server escapes them too, and if a plain keyword query still fails to parse, it retries once with
  every special character escaped.
- **Semantic search (`use_ai_search`)** runs a kNN search over text embeddings. Its `total` is
  always the 1,000-record kNN window, not a count of matches, and Samples have no embeddings, so it
  never returns them. The tool says both things in its output.
- **Matching repositories rank first.** The API boosts ResourceCatalog records, as the portal
  expects. The tool description tells the model it can leave them out with `types`.
- **A download link isn't always a file.** NDE stores no files; records describe data held
  elsewhere. `distribution.contentUrl` points straight at files for Figshare, Zenodo, PDB, Dryad,
  Harvard Dataverse and others, but at a web page for GEO series, BioProject, MassIVE, NICHD DASH
  and Project Tycho, and at a metadata service for OmicsDI and ProteomeXchange. GEO samples link
  both their page and their supplementary files. Search results therefore sort each record's links
  into files and pages, and `files_only` excludes the page-only repositories (GEO except for
  Samples). Results and records add short notes on getting data from repositories that link no
  files or need a sign-in or a request, such as SRA, dbGaP and ImmPort. The portal can't express
  `files_only`, so its links show every match.
- **Finding the data behind a paper.** About 310,000 datasets name the PubMed ids of their papers
  in `citation.pmid`, and about 79,000 name DOIs in `citation.doi`. `paper` searches those, plus
  `citedBy`, `isBasedOn` and the record's own `doi`. `citation.doi` and `citedBy.doi` are
  case-sensitive keyword fields, so the DOI is tried as given and in lower and upper case.
- **Exclusions** become `(NOT field:(...))` clauses in `extra_filter`; Elasticsearch treats a purely
  negative clause as "everything except", so `exclude` works with or without other filters.
- **Debug parameters** (`explain`, `raw`, `rawquery`, `dev`) are never sent.
- **Test questions:** six questions (repository rankings, a COVID-19 trend, RSV transcriptomics,
  malaria vaccine trials, phylogenetics software, parasite repositories) were all answered from
  the tool results, with portal links. Each took 5–13 tool calls.
