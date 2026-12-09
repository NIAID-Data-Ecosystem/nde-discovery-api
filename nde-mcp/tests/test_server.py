import pytest
from mcp import Client

from .conftest import load

pytestmark = pytest.mark.anyio


def text_of(result) -> str:
    return "".join(getattr(block, "text", "") for block in result.content)


async def test_tools_are_listed_read_only(server):
    async with Client(server) as client:
        tools = {t.name: t for t in (await client.list_tools()).tools}
    assert set(tools) == {"search_resources", "get_resource", "count_by_field", "list_repositories", "find_fields"}
    for tool in tools.values():
        assert tool.annotations.read_only_hint is True
        assert tool.annotations.destructive_hint is False


async def test_search_sends_filters_and_trims_fields(server, fake_api):
    fake_api.on("/query", json=load("search_influenza.json"))
    async with Client(server) as client:
        result = await client.call_tool(
            "search_resources",
            {"query": "HIV/AIDS", "types": ["Dataset"], "filters": {"species": "Homo sapiens"}, "date_from": "2020", "size": 3},
        )
    assert not result.is_error, text_of(result)
    params = fake_api.params()
    assert params["q"] == r"HIV\/AIDS"
    assert params["extra_filter"] == '(@type:("Dataset")) AND (species.name:("Homo sapiens")) AND (date:["2020-01-01" TO *])'
    assert params["size"] == "3" and params["from"] == "0"
    assert "description" in params["fields"] and "use_ai_search" not in params
    assert "https://portal.test/search?q=HIV%2FAIDS&filters=" in text_of(result)


async def test_semantic_search_sets_the_ai_flag(server, fake_api):
    fake_api.on("/query", json={"total": 1000, "hits": load("search_influenza.json")["hits"]})
    async with Client(server) as client:
        result = await client.call_tool("search_resources", {"query": "vaccine response in older adults", "semantic": True})
    assert fake_api.params()["use_ai_search"] == "true"
    assert "not a count" in text_of(result)


async def test_plain_query_parse_errors_are_retried_literally(server, fake_api):
    bad = {"code": 400, "success": False, "error": "search_phase_execution_exception"}
    fake_api.on("/query", json=load("search_influenza.json"))
    fake_api.on("/query", status=400, json=bad, when=lambda p: p["q"] == "IL-6 [human")
    async with Client(server) as client:
        result = await client.call_tool("search_resources", {"query": "IL-6 [human"})
    assert not result.is_error
    assert fake_api.params()["q"] == r"IL\-6 \[human"
    assert text_of(result).startswith("Special characters in the query were searched as plain text.")


async def test_field_query_errors_go_back_to_the_model(server, fake_api):
    bad = {"code": 400, "success": False, "error": "search_phase_execution_exception"}
    fake_api.on("/query", status=400, json=bad)
    async with Client(server) as client:
        result = await client.call_tool("search_resources", {"query": "species.name:(Homo"})
    assert result.is_error
    assert "search_phase_execution_exception" in text_of(result)
    assert "close every bracket" in text_of(result)
    assert len([r for r in fake_api.requests if r.url.path == "/v1/query"]) == 1


async def test_unknown_filter_fields_are_caught_before_the_api(server, fake_api):
    async with Client(server) as client:
        result = await client.call_tool("search_resources", {"query": "x", "filters": {"specie.name": "human"}})
    assert result.is_error and "Did you mean species.name" in text_of(result)
    assert not [r for r in fake_api.requests if r.url.path == "/v1/query"]


async def test_get_resource_quotes_the_id(server, fake_api):
    fake_api.on("/query", json=load("record_sdy2746.json"))
    async with Client(server) as client:
        result = await client.call_tool("get_resource", {"id": " SDY2746 "})
    assert fake_api.params()["q"] == '_id:"sdy2746"'
    assert "name: A Virion-Based Combination Vaccine" in text_of(result)


async def test_get_resource_rejects_ids_that_would_change_the_query(server, fake_api):
    async with Client(server) as client:
        result = await client.call_tool("get_resource", {"id": 'x" OR _id:"y'})
    assert result.is_error
    assert not fake_api.requests


async def test_get_resource_reports_missing_records(server, fake_api):
    fake_api.on("/query", json={"total": 0, "hits": []})
    async with Client(server) as client:
        result = await client.call_tool("get_resource", {"id": "nope_1"})
    assert result.is_error and "No public NDE record" in text_of(result)


async def test_count_by_field_builds_facets_and_histogram(server, fake_api):
    fake_api.on("/query", json=load("counts_tuberculosis.json"))
    async with Client(server) as client:
        result = await client.call_tool(
            "count_by_field", {"fields": ["includedInDataCatalog.name", "infectiousAgent", "date"], "query": "tuberculosis", "limit": 5}
        )
    params = fake_api.params()
    assert params["facets"] == "includedInDataCatalog.name,infectiousAgent.name"
    assert params["facet_size"] == "5" and params["size"] == "0"
    assert params["hist"] == "date" and params["hist_interval"] == "year"
    text = text_of(result)
    assert "infectiousAgent.name:\n  mycobacterium tuberculosis:" in text
    assert "date by year:" in text


async def test_list_repositories(server, fake_api):
    fake_api.on("/query", json=load("repository_counts.json"), when=lambda p: p.get("facets") == "includedInDataCatalog.name")
    async with Client(server) as client:
        text = text_of(await client.call_tool("list_repositories", {}))
    assert text.startswith("NDE covers")
    assert "1. NCBI Gene Expression Omnibus (NCBI GEO)" in text


async def test_find_fields(server):
    async with Client(server) as client:
        text = text_of(await client.call_tool("find_fields", {"search": "species"}))
        default = text_of(await client.call_tool("find_fields", {}))
    assert "- species.name: exact value, any case" in text
    assert default.startswith("Most useful fields")


async def test_api_outages_become_tool_errors(server, fake_api):
    fake_api.on("/query", status=503, json={"code": 503})
    async with Client(server) as client:
        result = await client.call_tool("search_resources", {"query": "x"})
    assert result.is_error and "HTTP 503" in text_of(result)


async def test_repository_short_names_are_expanded_and_reported(server, fake_api):
    fake_api.on("/query", json=load("search_influenza.json"))
    fake_api.on("/query", json=load("repository_counts.json"), when=lambda p: p.get("facets") == "includedInDataCatalog.name")
    async with Client(server) as client:
        result = await client.call_tool("search_resources", {"query": "malaria vaccine", "filters": {"includedInDataCatalog.name": "ImmPort"}})
    assert fake_api.params()["extra_filter"] == '(includedInDataCatalog.name:("Immunology Database and Analysis Portal (ImmPort)"))'
    assert text_of(result).startswith('Repository "ImmPort" was read as "Immunology Database and Analysis Portal (ImmPort)".')


async def test_files_only_filters_the_api_but_not_the_portal_link(server, fake_api):
    fake_api.on("/query", json=load("search_influenza.json"))
    async with Client(server) as client:
        result = await client.call_tool("search_resources", {"query": "influenza", "types": ["Dataset"], "files_only": True})
    assert not result.is_error, text_of(result)
    params = fake_api.params()
    assert params["extra_filter"].startswith('(@type:("Dataset")) AND (_exists_:distribution.contentUrl')
    assert "distribution.contentUrl" in params["fields"]
    text = text_of(result)
    assert "can't limit a search to records with files" in text
    link = text.split("Portal search: ")[1].split("\n")[0]
    assert "_exists_" not in link and "filters=%28%40type" in link


async def test_count_by_field_can_count_only_records_with_files(server, fake_api):
    fake_api.on("/query", json=load("counts_tuberculosis.json"))
    async with Client(server) as client:
        result = await client.call_tool("count_by_field", {"fields": ["includedInDataCatalog.name"], "files_only": True})
    assert not result.is_error, text_of(result)
    assert fake_api.params()["extra_filter"].startswith("(_exists_:distribution.contentUrl")
    assert "public NDE records" not in text_of(result)


async def test_starter_prompts(server):
    async with Client(server) as client:
        prompts = {p.name: p for p in (await client.list_prompts()).prompts}
        assert set(prompts) == {"get_started", "find_datasets", "get_the_data", "size_up_topic"}
        topic = prompts["find_datasets"].arguments[0]
        assert topic.name == "topic" and topic.required and topic.description
        result = await client.get_prompt("find_datasets", {"topic": "malaria drug resistance"})
    assert "about malaria drug resistance." in result.messages[0].content.text
