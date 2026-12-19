"""Optional HTTP transport compression. Never contact an upstream service."""

import json
import logging

import httpx
import pytest

from headroom.providers.codex.responses import codex_responses_http_url
from tests.test_responses_stream_boundaries import DONE, asgi_result, event, proxy_fixture

zstd = pytest.importorskip("zstandard")


async def send_body(client, raw, *, eligible=True, mutated=False, url=None):
    proxy = proxy_fixture()
    proxy.http_client = client
    return await asgi_result(
        await proxy._stream_response(
            url=url or codex_responses_http_url(),
            headers={"content-type": "application/json"},
            body=json.loads(raw),
            provider="openai",
            model="gpt-5.4",
            request_id="wire-test",
            original_tokens=100,
            optimized_tokens=90,
            tokens_saved=10,
            transforms_applied=[],
            tags={},
            optimization_latency=0,
            original_body_bytes=raw,
            body_mutated=mutated,
            codex_zstd_input=eligible,
        )
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    ["on", "mutated", "off", "small", "plain", "other", "failure", "rejected", "upload", "timeout"],
)
async def test_wire(case, monkeypatch, caplog):
    monkeypatch.setenv("HEADROOM_CODEX_HTTP_ZSTD", "0" if case == "off" else "1")
    sensitive = "synthetic-private-marker"
    raw = json.dumps(
        {"input": sensitive + ("x" * (10 if case == "small" else 1100000)), "stream": True}
    ).encode()
    requests = []

    async def capture(req):
        requests.append(req)
        if case in ("upload", "timeout"):
            trace = req.extensions["trace"]
            await trace("http2.send_request_body.started", {"payload": sensitive})
            if case == "upload":
                raise httpx.WriteTimeout(sensitive)
            await trace("http2.send_request_body.complete", {"payload": sensitive})
            raise httpx.ReadTimeout(sensitive)
        if case == "rejected":
            return httpx.Response(415, json={"error": {"message": "unsupported"}})
        return httpx.Response(
            200, content=event(DONE), headers={"content-type": "text/event-stream"}
        )

    caplog.set_level(logging.INFO, logger="headroom.proxy")
    async with httpx.AsyncClient(transport=httpx.MockTransport(capture)) as client:
        if case == "failure":
            monkeypatch.setattr(
                zstd,
                "ZstdCompressor",
                lambda **kw: (_ for _ in ()).throw(zstd.ZstdError(sensitive)),
            )
        status, body = await send_body(
            client,
            raw,
            eligible=case != "plain",
            mutated=case == "mutated",
            url="https://test.invalid/v1/responses" if case == "other" else None,
        )
    assert len(requests) == 1
    request = requests[0]
    assert int(request.headers["content-length"]) == len(request.content)
    if case in ("on", "mutated", "rejected", "upload", "timeout"):
        assert request.headers["content-encoding"] == "zstd"
        assert len(request.content) < len(raw)
        expected = (
            json.dumps(json.loads(raw), separators=(",", ":")).encode()
            if case == "mutated"
            else raw
        )
        assert zstd.ZstdDecompressor().decompress(request.content) == expected
    else:
        assert "content-encoding" not in request.headers
        assert request.content == raw
    assert sensitive not in caplog.text and sensitive.encode() not in body
    if case == "timeout":
        assert status == 504 and "phase=await_headers" in caplog.text
    elif case == "upload":
        assert status == 504 and "phase=upload" in caplog.text
    elif case == "rejected":
        assert status == 415
    else:
        assert (status, body) == (200, event(DONE))


@pytest.mark.parametrize(
    "enabled,subscription,encoded",
    [(True, True, True), (False, True, True), (True, False, True), (True, True, False)],
)
def test_http_entrypoint(monkeypatch, enabled, subscription, encoded):
    from fastapi.testclient import TestClient

    from tests.test_codex_responses_passthrough_bytes import _make_client

    if enabled:
        monkeypatch.setenv("HEADROOM_CODEX_HTTP_ZSTD", "1")
    else:
        monkeypatch.delenv("HEADROOM_CODEX_HTTP_ZSTD", raising=False)
    raw = json.dumps({"model": "gpt-5.4", "input": "synthetic" * 125000, "stream": True}).encode()
    headers = {
        "content-type": "application/json",
        "originator": "codex_desktop",
        "authorization": "Bearer synthetic",
    }
    if subscription:
        headers["chatgpt-account-id"] = "synthetic"
    if encoded:
        headers["content-encoding"] = "zstd"
    app = _make_client()
    captured = []

    async def send(request, **kwargs):
        captured.append(request)
        return httpx.Response(
            200,
            request=request,
            stream=httpx.ByteStream(event(DONE)),
            headers={"content-type": "text/event-stream"},
        )

    with TestClient(app) as client:
        monkeypatch.setattr(app.state.proxy.http_client, "send", send)
        response = client.post(
            "/v1/responses",
            headers=headers,
            content=zstd.ZstdCompressor(level=3).compress(raw) if encoded else raw,
        )
    assert response.status_code == 200 and response.content == event(DONE)
    (req,) = captured
    if enabled and subscription and encoded:
        assert str(req.url) == codex_responses_http_url()
        assert req.headers["content-encoding"] == "zstd"
        assert zstd.ZstdDecompressor().decompress(req.content) == raw
    else:
        assert "content-encoding" not in req.headers
        assert req.content == raw
