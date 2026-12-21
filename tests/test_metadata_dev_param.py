import ast
import asyncio
import json
import sys
from pathlib import Path
from types import SimpleNamespace


WEB_DIR = Path(__file__).resolve().parents[1] / "nde-web"
sys.path.insert(0, str(WEB_DIR))

import handlers  # noqa: E402
from biothings.web.applications import BiothingsAPI  # noqa: E402
from biothings.web.settings import default as biothings_defaults  # noqa: E402
from tornado.httputil import HTTPServerRequest  # noqa: E402
from tornado.web import Application  # noqa: E402


class _FakeMetadata:
    async def refresh(self, biothing_type):
        return {}

    def get_metadata(self, biothing_type):
        return {
            "_biothing": "dataset",
            "_indices": ["nde_all_test_index"],
            "build_version": "20261109",
            "src": {},
        }


def _metadata_response(config, dev=True):
    handlers._metadata_json_cache.clear()
    handler = handlers.NDESourceHandler.__new__(handlers.NDESourceHandler)
    handler.application = SimpleNamespace(
        biothings=SimpleNamespace(
            config=config,
            devinfo=SimpleNamespace(
                get=lambda: {"python-package-info": ["tornado 6.5.3"]}
            ),
        )
    )
    handler.metadata = _FakeMetadata()
    handler.pipeline = SimpleNamespace(formatter=None)
    handler.biothing_type = None
    handler.args = SimpleNamespace(dev=dev, raw=False)
    handler.extras = lambda meta: meta
    # dev responses go through biothings, which passes finish() a dict. The
    # plain response is written as cached JSON bytes before finish().
    handler.set_header = lambda name, value: None
    handler._finished = False
    handler._write_buffer = []
    sent = []
    handler.finish = lambda chunk=None: sent.append(chunk)

    asyncio.run(handler.get())

    if sent[0] is None:
        return json.loads(b"".join(handler._write_buffer))
    return sent[0]


def test_metadata_ignores_dev_param_by_default():
    for config in (SimpleNamespace(), SimpleNamespace(ALLOW_METADATA_DEV=False)):
        meta = _metadata_response(config)

        assert meta == {"build_version": "20261109", "src": {}}


def test_metadata_dev_param_works_when_host_allows_it():
    meta = _metadata_response(SimpleNamespace(ALLOW_METADATA_DEV=True))

    assert meta["software"] == {"python-package-info": ["tornado 6.5.3"]}
    assert meta["_indices"] == ["nde_all_test_index"]


def test_every_metadata_url_reaches_the_dev_param_guard(monkeypatch):
    # biothings registers its own /metadata and /v1/metadata routes with a
    # handler that honors dev=true. Both URLs have to reach NDESourceHandler.
    # Importing config_web extends biothings' shared APP_LIST, so give it a copy.
    monkeypatch.setattr(
        biothings_defaults, "APP_LIST", list(biothings_defaults.APP_LIST)
    )
    monkeypatch.delitem(sys.modules, "config_web", raising=False)
    import config_web

    biothings = SimpleNamespace(
        config=SimpleNamespace(
            APP_LIST=config_web.APP_LIST,
            APP_PREFIX=biothings_defaults.APP_PREFIX,
            APP_VERSION=biothings_defaults.APP_VERSION,
        ),
        metadata=SimpleNamespace(types=[None]),
    )
    app = Application(BiothingsAPI._get_handlers(biothings))

    for path in ("/metadata", "/metadata/", "/v1/metadata", "/v1/metadata/"):
        request = HTTPServerRequest(method="GET", uri=f"{path}?dev=true")
        handler_class = app.find_handler(request).handler_class

        assert issubclass(handler_class, handlers.NDESourceHandler), path


def test_shared_config_keeps_metadata_dev_off():
    tree = ast.parse((WEB_DIR / "config_web.py").read_text())
    settings = {
        node.targets[0].id: node.value.value
        for node in tree.body
        if isinstance(node, ast.Assign)
        and isinstance(node.targets[0], ast.Name)
        and isinstance(node.value, ast.Constant)
    }

    assert settings["ALLOW_METADATA_DEV"] is False
