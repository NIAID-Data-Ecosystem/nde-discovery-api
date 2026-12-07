"""Offline test helpers: the server runs in-process against a mocked NDE API.

Fixtures in tests/fixtures are trimmed copies of real prod responses (2026-12-04).
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx2
import pytest

from nde_mcp.api import NDEClient, Settings
from nde_mcp.server import build_server

FIXTURES = Path(__file__).parent / "fixtures"
SETTINGS = Settings(api_url="https://api.test/v1", portal_url="https://portal.test")


def load(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


class FakeAPI:
    """Routes requests to canned responses and records every request it sees."""

    def __init__(self) -> None:
        self.requests: list[httpx2.Request] = []
        self.routes: list[tuple[Callable[[httpx2.Request], bool], Callable[[httpx2.Request], httpx2.Response]]] = []
        self.on("/metadata/fields", json=load("fields_subset.json"))
        self.on("/metadata", json=load("metadata_subset.json"))

    def on(self, path: str, *, json: Any = None, status: int = 200, when: Callable[[dict], bool] | None = None):
        def match(request: httpx2.Request) -> bool:
            params = dict(request.url.params)
            return request.url.path == f"/v1{path}" and (when is None or when(params))

        self.routes.insert(0, (match, lambda request: httpx2.Response(status, json=json)))
        return self

    def handler(self, request: httpx2.Request) -> httpx2.Response:
        self.requests.append(request)
        for match, respond in self.routes:
            if match(request):
                return respond(request)
        return httpx2.Response(404, json={"code": 404, "success": False, "error": "no fake route"})

    def params(self, index: int = -1) -> dict[str, str]:
        queries = [r for r in self.requests if r.url.path == "/v1/query"]
        return dict(queries[index].url.params)


@pytest.fixture
def fake_api() -> FakeAPI:
    return FakeAPI()


@pytest.fixture
def server(fake_api: FakeAPI):
    client = NDEClient(SETTINGS, transport=httpx2.MockTransport(fake_api.handler))
    return build_server(SETTINGS, client)
