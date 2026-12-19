import asyncio
import threading
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from headroom.proxy.handlers import openai
from headroom.proxy.server import ProxyConfig, create_app
from headroom.transforms import kompress_compressor as kc


def test_readiness_follows_background_model_load(monkeypatch, caplog):
    cache = {}
    threads = {}
    monkeypatch.setattr(kc, "_kompress_cache", cache)
    monkeypatch.setattr(kc, "_download_threads", threads)
    monkeypatch.setattr(kc, "_download_errors", {})
    monkeypatch.delenv("HEADROOM_KOMPRESS_ENDPOINT", raising=False)
    monkeypatch.setenv("HEADROOM_SKIP_UPSTREAM_CHECK", "1")
    started = threading.Event()
    release = threading.Event()
    load_fails = True

    def load(model_id, _device, *, allow_download):
        assert allow_download
        started.set()
        assert release.wait(3)
        if load_fails:
            raise ValueError("SYNTHETIC_PRIVATE_MARKER")
        cache[model_id] = (object(), object(), "onnx")

    monkeypatch.setattr(kc, "_load_kompress", load)
    app = create_app(ProxyConfig(optimize=False, stateless=True, cost_tracking_enabled=False))
    with TestClient(app, base_url="http://127.0.0.1", client=("127.0.0.1", 50000)) as client:

        def status():
            response = client.get("/readyz")
            assert response.status_code == 200
            return response.json()["checks"]["kompress"]

        assert status()["state"] == "deferred"
        assert threads == {}
        kc.ensure_background_download()
        assert started.wait(2)
        try:
            assert status()["state"] == "loading"
        finally:
            release.set()
            threads[kc.HF_MODEL_ID].join(2)
        failed = status()
        assert failed["state"] == "error"
        assert failed["error"] == "ValueError"
        assert "SYNTHETIC_PRIVATE_MARKER" not in str(failed) + caplog.text

        load_fails = False
        kc.ensure_background_download()
        threads[kc.HF_MODEL_ID].join(2)
        assert status() == {
            "enabled": True,
            "ready": True,
            "status": "healthy",
            "state": "loaded",
            "backend": "onnx",
            "error": None,
        }
        assert client.get("/debug/warmup").json()["kompress_runtime"] == status()
        assert kc.unload_kompress_model(kc.HF_MODEL_ID)
        assert status()["state"] == "deferred"


def test_responses_executor_leaves_original_payload_available_on_failure(monkeypatch):
    payload = {"instructions": "original", "reasoning": {"effort": "high"}}

    def shape(working, **_):
        working["instructions"] = "modified"
        working["reasoning"]["effort"] = "low"
        return [], True

    def compress(working, **_):
        assert working["instructions"] == "modified"
        assert working["reasoning"]["effort"] == "low"
        raise TimeoutError("synthetic")

    async def run(fn, *, timeout):
        return fn()

    monkeypatch.setattr(openai, "_shape_openai_responses_payload", shape)
    handler = SimpleNamespace(
        _run_compression_in_executor=run, _compress_openai_responses_payload=compress
    )
    with pytest.raises(TimeoutError, match="synthetic"):
        asyncio.run(
            openai.OpenAIHandlerMixin._compress_openai_responses_payload_in_executor(
                handler,
                payload,
                model="test",
                request_id="r4",
            )
        )
    assert payload == {"instructions": "original", "reasoning": {"effort": "high"}}
