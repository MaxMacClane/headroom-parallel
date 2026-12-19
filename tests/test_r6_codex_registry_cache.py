import asyncio
from collections import deque
from types import SimpleNamespace

import httpx
import pytest
from fastapi import Request

from headroom.providers.codex import model_metadata as registry
from tests.test_provider_codex_model_metadata import _jwt


def models(*names):
    return httpx.Response(200, json={"models": [{"slug": name} for name in names]})


class RegistryClient:
    def __init__(self, *responses):
        self.responses = deque(responses)
        self.calls = []

    async def get(self, url, **kwargs):
        self.calls.append((url, kwargs["headers"]))
        result = self.responses.popleft()
        if isinstance(result, Exception):
            raise result
        return result


@pytest.fixture
def clock(monkeypatch):
    now = SimpleNamespace(value=1.0)
    monkeypatch.setattr(registry, "time", SimpleNamespace(monotonic=lambda: now.value))
    return now


def test_cached_registry_limits_retries_and_recovers(clock, caplog):
    async def exercise():
        cache = registry.CodexModelRegistryCache()
        client = RegistryClient(
            models("first"),
            httpx.Response(503, text="SYNTHETIC_RESPONSE_BODY"),
            ValueError("SYNTHETIC_LOCAL_EXCEPTION"),
            httpx.Response(200, json={"models": [{"slug": ""}]}),
            models("recovered"),
            httpx.Response(403),
        )
        headers = {"authorization": "Bearer synthetic", "chatgpt-account-id": "one"}

        async def get():
            data, source = await cache.get(client, headers, "0.135.0")
            return [entry["slug"] for entry in data or ()], source

        assert await get() == (["first"], "fresh")
        assert await get() == (["first"], "fresh")
        clock.value += 300
        assert await get() == (["first"], "stale")
        assert await get() == (["first"], "stale")
        assert len(client.calls) == 2
        for expected_calls in (3, 4):
            clock.value += 30
            assert await get() == (["first"], "stale")
            assert len(client.calls) == expected_calls
        clock.value += 30
        assert await get() == (["recovered"], "fresh")
        clock.value += 300
        assert await get() == ([], "fallback")
        assert await get() == ([], "fallback")
        assert len(client.calls) == 6

    asyncio.run(exercise())
    assert "SYNTHETIC_RESPONSE_BODY" not in caplog.text
    assert "SYNTHETIC_LOCAL_EXCEPTION" not in caplog.text


def test_concurrent_model_routes_share_refresh_even_if_one_caller_cancels():
    async def exercise():
        started = asyncio.Event()
        release = asyncio.Event()

        class SlowClient(RegistryClient):
            async def get(self, url, **kwargs):
                started.set()
                await release.wait()
                return await super().get(url, **kwargs)

        cache = registry.CodexModelRegistryCache()
        client = SlowClient(models("gpt-5.4"), models("other-version"), models("other-account"))

        def request(request_id, account="account-one", version="0.135.0"):
            token = _jwt({"https://api.openai.com/auth": {"chatgpt_account_id": account}})
            return Request(
                {
                    "type": "http",
                    "method": "GET",
                    "path": "/v1/models",
                    "query_string": f"client_version={version}".encode(),
                    "headers": [
                        (b"authorization", f"Bearer {token}".encode()),
                        (b"x-request-id", request_id.encode()),
                    ],
                }
            )

        async def lookup(request_id, path, **kwargs):
            return await registry.handle_chatgpt_model_metadata(
                client,
                request(request_id, **kwargs),
                path,
                registry_cache=cache,
            )

        first = asyncio.create_task(lookup("a", "/backend-api/models"))
        await asyncio.wait_for(started.wait(), 1)
        detail = asyncio.create_task(lookup("b", "/backend-api/models/gpt-5.4"))
        listing = asyncio.create_task(lookup("c", "/backend-api/models"))
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        release.set()
        for response in await asyncio.wait_for(asyncio.gather(detail, listing), 1):
            assert response.status_code == 200
            assert response.headers["x-headroom-model-registry"] == "fresh"
            assert b"gpt-5.4" in response.body
        assert len(client.calls) == 1
        assert (
            b"other-version" in (await lookup("d", "/backend-api/models", version="0.136.0")).body
        )
        assert (
            b"other-account"
            in (await lookup("e", "/backend-api/models", account="account-two")).body
        )
        assert len(client.calls) == 3
        await cache.aclose()

    asyncio.run(exercise())


def test_cold_timeout_uses_existing_fallback_and_recovers(clock, monkeypatch):
    async def exercise():
        options = registry.CodexModelRegistryOptions(timeout_seconds=0.02)
        monkeypatch.setattr(registry, "CodexModelRegistryOptions", lambda: options)
        calls = 0

        class Client:
            async def get(self, *args, **kwargs):
                nonlocal calls
                calls += 1
                if calls == 1:
                    await asyncio.sleep(10)
                return models("gpt-5.4")

        cache = registry.CodexModelRegistryCache()
        token = _jwt({"https://api.openai.com/auth": {"chatgpt_account_id": "account"}})
        request = Request(
            {
                "type": "http",
                "method": "GET",
                "path": "/v1/models",
                "query_string": b"",
                "headers": [(b"authorization", f"Bearer {token}".encode())],
            }
        )
        client = Client()

        async def get():
            return await registry.handle_chatgpt_model_metadata(
                client,
                request,
                "/backend-api/models",
                registry_cache=cache,
            )

        first = await get()
        assert first.status_code == 200
        assert first.headers["x-headroom-model-registry"] == "fallback"
        assert (await get()).headers["x-headroom-model-registry"] == "fallback"
        assert calls == 1
        clock.value += 30
        assert (await get()).headers["x-headroom-model-registry"] == "fresh"
        assert calls == 2

    asyncio.run(exercise())


def test_last_success_is_not_reused_after_stale_window(clock):
    async def exercise():
        cache = registry.CodexModelRegistryCache()
        client = RegistryClient(models("first"), httpx.Response(503))
        headers = {"authorization": "Bearer synthetic"}
        assert (await cache.get(client, headers, None))[1] == "fresh"
        clock.value += 3600
        assert await cache.get(client, headers, None) == (None, "fallback")
        assert await cache.get(client, headers, None) == (None, "fallback")
        assert len(client.calls) == 2

    asyncio.run(exercise())


def test_registry_refresh_does_not_block_responses_stream():
    from unittest.mock import AsyncMock

    from tests.test_h2_stream_reset_retry import _good_stream_response, _mock_proxy
    from tests.test_r5_responses_transport import open_responses_stream

    async def exercise():
        proxy = _mock_proxy()
        proxy.config.request_timeout_seconds = 2
        cached = registry.CodexModelRegistryCache()
        loading = asyncio.Event()
        release = asyncio.Event()

        async def get(*args, **kwargs):
            loading.set()
            await release.wait()
            return httpx.Response(503)

        proxy.http_client.get = AsyncMock(side_effect=get)
        proxy.http_client.send = AsyncMock(
            return_value=_good_stream_response([b'data: {"type":"response.completed"}\n\n'])
        )
        pending = asyncio.create_task(
            cached.get(proxy.http_client, {"authorization": "Bearer test"}, None)
        )
        try:
            await asyncio.wait_for(loading.wait(), 1)
            stream = await asyncio.wait_for(open_responses_stream(proxy), 1)
            assert b"response.completed" in b"".join([part async for part in stream.body_iterator])
            assert not pending.done()
        finally:
            release.set()
            assert await pending == (None, "fallback")

    asyncio.run(exercise())
