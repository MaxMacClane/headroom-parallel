"""Optional HTTP transport compression. Never contact an upstream service."""

import json
import logging

import httpx
import pytest

from headroom.providers.codex.responses import codex_responses_http_url
from tests.test_responses_stream_boundaries import DONE, asgi_result, event, proxy_fixture

zstd = pytest.importorskip("zstandard")


async def send_body(client, raw, *, eligible=True, mutated=False, url=None, proxy=None):
    proxy = proxy or proxy_fixture()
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
            codex_subscription=eligible,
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
    if enabled and subscription:
        assert str(req.url) == codex_responses_http_url()
        assert req.headers["content-encoding"] == "zstd"
        assert zstd.ZstdDecompressor().decompress(req.content) == raw
    else:
        assert "content-encoding" not in req.headers
        assert req.content == raw


@pytest.mark.asyncio
@pytest.mark.parametrize("encoding", ["identity", "gzip", "zstd"])
@pytest.mark.parametrize("size", [4096, 65536, 131072])
async def test_upload_and_fragmented_reply_are_independent(size, encoding, monkeypatch):
    import gzip

    monkeypatch.setenv("HEADROOM_CODEX_HTTP_ZSTD", "1")
    raw = b'{"input":"' + b"x" * (size - 12) + b'"}'
    assert len(raw) == size
    reply = event('{"type":"response.output_text.delta","delta":"Привет"}') + event(DONE)
    wire = {
        "identity": reply,
        "gzip": gzip.compress(reply),
        "zstd": zstd.ZstdCompressor().compress(reply),
    }[encoding]

    class Fragmented(httpx.AsyncByteStream):
        async def __aiter__(self):
            for i in range(0, len(wire), 3):
                yield wire[i : i + 3]

    async def capture(request):
        if size < 131072:
            assert request.content == raw and "content-encoding" not in request.headers
        else:
            assert request.headers.get("content-encoding") == "zstd"
            assert zstd.ZstdDecompressor().decompress(request.content) == raw
        return httpx.Response(
            200,
            stream=Fragmented(),
            headers={"content-encoding": encoding, "content-type": "text/event-stream"},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(capture)) as client:
        assert await send_body(client, raw) == (200, reply)


def test_adaptive_limits():
    from headroom.proxy.codex_upload import update_rate, worthwhile

    # One millisecond net saving, exactly 20% fewer bytes.
    assert worthwhile(100000, 80000, 100, 0.6)
    assert not worthwhile(100000, 80001, 2, 0.1)
    assert not worthwhile(100000, 80000, 100, 0.61)
    assert not worthwhile(100000, 80000, 1000, 0.1)
    assert worthwhile(100000, 80000, 2, 10)
    assert update_rate(None, 250000, 0.01) is None
    assert update_rate(10, 1000000, 0.0) == 10
    assert update_rate(None, 1000000, 4) == 2
    assert update_rate(2, 1000000, 1) == 3.5


@pytest.mark.asyncio
async def test_skip_before_worker(monkeypatch):
    from headroom.proxy import codex_upload

    def unexpected(_):
        pytest.fail("should avoid compression work")

    monkeypatch.setattr(codex_upload, "_candidate", unexpected)
    for size, rate in [
        (65535, 2),
        (65536, None),
        (131071, 50),
        (65536, 1000),
        (codex_upload.MAX_BYTES + 1, 2),
    ]:
        raw = bytes(size)
        assert await codex_upload.encode_upload(raw, "skip", rate) is raw


@pytest.mark.asyncio
@pytest.mark.parametrize("size", [131072, 1048576])
async def test_low_gain_rejected(monkeypatch, size):
    import random

    from headroom.proxy.codex_upload import encode_upload

    data = json.dumps(
        {
            "input": "".join(
                random.Random(10).choices(
                    [chr(i) for i in range(32, 127) if i not in (34, 92)], k=size
                )
            )
        }
    ).encode()
    lengths = []
    original = zstd.ZstdCompressor(level=1)

    class Recording:
        def compress(self, raw):
            lengths.append(len(raw))
            return original.compress(raw)

    monkeypatch.setattr(zstd, "ZstdCompressor", lambda **kwargs: Recording())
    assert await encode_upload(data, "noisy", 2) is data
    assert lengths == ([12288] if size >= 262144 else [len(data)])


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [200, 415])
async def test_only_learn_from_successful_uploads(monkeypatch, status):
    import base64
    import random

    monkeypatch.setenv("HEADROOM_CODEX_HTTP_ZSTD", "1")
    data = json.dumps(
        {"input": base64.b64encode(random.Random(42).randbytes(550000)).decode()}
    ).encode()
    proxy = proxy_fixture()
    attempts = []

    async def capture(req):
        attempts.append(len(req.content))
        assert req.headers["content-encoding"] == "zstd"
        trace = req.extensions["trace"]
        await trace("http2.send_request_body.started", {})
        await trace("http2.send_request_body.complete", {})
        return httpx.Response(
            status, content=event(DONE), headers={"content-type": "text/event-stream"}
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(capture)) as client:
        assert (await send_body(client, data, proxy=proxy))[0] == status
    assert len(attempts) == 1 and attempts[0] > 262144
    assert (proxy._codex_upload_mbps is not None) == (status == 200)


@pytest.mark.asyncio
async def test_slow_link_can_pack_64_kib():
    from headroom.proxy.codex_upload import encode_upload

    data = b"x" * 65536
    assert zstd.ZstdDecompressor().decompress(await encode_upload(data, "slow", 2.1)) == data
