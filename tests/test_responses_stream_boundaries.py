"""Transport contracts for Responses, using synthetic upstream events."""

import asyncio
import json
import sys
from unittest.mock import AsyncMock, Mock, patch

import httpx
import pytest

from tests.test_openai_codex_ws_lifecycle import (
    _DummyOpenAIHandler,
    _FakeUpstream,
    _FakeWebSocket,
    _first_frame,
    _make_fake_websockets_module,
)
from tests.test_proxy_streaming_request_logger import _build_proxy_with_real_logger
from tests.test_r5_responses_transport import open_responses_stream
from tests.test_ws_http_fallback import (
    FakeHttpClient,
    FakeStreamResponse,
    FakeWebSocket,
    _make_handler,
)

CREATED = '{"type":"response.created","response":{"id":"synthetic"}}'
DONE = '{"type":"response.completed","response":{"id":"synthetic"}}'


def event(s):
    return ("data: " + s + "\r\n\r\n").encode()


def proxy_fixture():

    proxy = _build_proxy_with_real_logger(log_full_messages=False)
    proxy.metrics.record_failed = AsyncMock()
    proxy.config.request_timeout_seconds = 1
    proxy.config.retry_enabled = True
    proxy.config.retry_max_attempts = 3
    proxy._active_streams = set()
    proxy._mid_turn_queues = {}
    proxy._cleanup_mid_turn_stream = Mock(wraps=proxy._cleanup_mid_turn_stream)
    proxy._record_request_outcome = AsyncMock(wraps=proxy._record_request_outcome)
    return proxy


async def asgi_result(response):
    events = []

    async def send(message):
        events.append(message)

    async def receive():
        await asyncio.Event().wait()

    await asyncio.wait_for(
        response({"type": "http", "asgi": {"spec_version": "2.4"}}, receive, send), 2
    )
    assert events[0]["type"] == "http.response.start"
    assert not events[-1].get("more_body")
    return events[0]["status"], b"".join(e.get("body", b"") for e in events)


@pytest.mark.asyncio
async def test_header_deadline_actual_asgi():
    p = proxy_fixture()
    cancelled = asyncio.Event()

    async def hold(*args, **kwargs):
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    p.http_client.send = AsyncMock(side_effect=hold)
    response = await asyncio.wait_for(open_responses_stream(p), 3)
    status, body = await asgi_result(response)
    assert cancelled.is_set() and p.http_client.send.await_count == 1
    assert status == 504
    assert json.loads(body)["error"]["code"] == "upstream_timeout"
    assert not p._active_streams
    p.metrics.record_failed.assert_awaited_once()
    p.metrics.record_request.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "empty",
        "early",
        "truncated",
        "no_separator",
        "read_error",
        "completed",
        "failed",
        "incomplete",
        "done_only",
        "cancelled",
        "error",
        "late_reset",
    ],
)
async def test_stream_end(case):
    p = proxy_fixture()
    payload = {
        "empty": b"",
        "done_only": event("[DONE]"),
        "cancelled": event('{"type":"response.cancelled"}'),
        "error": event('{"type":"error","code":"upstream_error"}'),
        "late_reset": event(DONE),
        "early": event(CREATED),
        "no_separator": event(CREATED) + event(DONE).rstrip(),
        "truncated": event(CREATED) + b'data: {"type":"response.com',
        "read_error": event(CREATED),
        "completed": event(CREATED) + event(DONE),
        "failed": event('{"type":"response.failed","response":{"status":"failed"}}'),
        "incomplete": event('{"type":"response.incomplete","response":{"status":"incomplete"}}'),
    }[case]

    class Source(httpx.AsyncByteStream):
        async def __aiter__(self):
            for i in range(0, len(payload), 3):
                yield payload[i : i + 3]
            if case in ("read_error", "late_reset"):
                raise httpx.ReadTimeout("synthetic")

    upstream = httpx.Response(
        200,
        stream=Source(),
        headers={"content-type": "text/event-stream"},
        request=httpx.Request("POST", "https://test.invalid/v1/responses"),
    )
    p.http_client.send = AsyncMock(return_value=upstream)
    status, body = await asgi_result(await open_responses_stream(p))
    assert upstream.is_closed and not p._active_streams and p.http_client.send.await_count == 1
    drain = p._cleanup_mid_turn_stream.call_args.kwargs["drain_pending_messages"]
    outcome = p._record_request_outcome.call_args.args[0]
    assert status == 200
    assert drain == (case in {"completed", "late_reset"})
    if case in {"empty", "early", "truncated", "no_separator", "read_error", "done_only"}:
        # An incomplete SSE frame must not be dispatched by appending a separator.
        expected = event(CREATED) if case in {"truncated", "no_separator"} else payload
        assert body.startswith(expected)
        tail = body[len(expected) :].lstrip()
        assert tail.startswith(b"event: response.failed\ndata: ")
        failure = json.loads(tail.split(b"data: ", 1)[1])
        assert failure["response"]["status"] == "failed"
        assert failure["response"]["error"]["code"] in {"upstream_timeout", "upstream_eof"}
        assert b"response.completed" not in tail
    else:
        assert body == payload
    if case in {"completed", "late_reset", "incomplete", "cancelled"}:
        assert outcome.status_code == 200
        p.metrics.record_request.assert_awaited_once()
        p.metrics.record_failed.assert_not_awaited()
    else:
        assert outcome.status_code >= 500
        p.metrics.record_request.assert_not_awaited()
        p.metrics.record_failed.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("second", [False, True])
async def test_ws_clean_eof(second):
    ready = asyncio.Event()
    sent = asyncio.Event()

    class Server(_FakeUpstream):
        async def _iter(self):
            if second:
                yield DONE
                ready.set()
                await sent.wait()
            yield CREATED

        async def send(self, text):
            await super().send(text)
            if len(self.sent) == 2:
                sent.set()

    class Client(_FakeWebSocket):
        async def receive_text(self):
            if second and len(self._frames) == 1:
                await ready.wait()
            return await super().receive_text()

    h = _DummyOpenAIHandler()
    ws = Client(frames=[_first_frame() for _ in range(1 + int(second))], hold_after_initial=True)
    server = Server([])
    with patch.dict(sys.modules, {"websockets": _make_fake_websockets_module(server)}):
        await asyncio.wait_for(h.handle_openai_responses_ws(ws), 2)
    assert ws.sent_text[:-1] == ([DONE] if second else []) + [CREATED]
    assert json.loads(ws.sent_text[-1])["type"] == "response.failed"
    assert ws.close_code == 1011
    assert h.metrics.termination_causes == ["upstream_error"]
    assert h.ws_sessions.active_count() == h.metrics.active_relay_tasks == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["", "data:" + DONE + "\n\n", "data: " + DONE + "\n\n"])
async def test_fallback(end):
    h = _make_handler()
    ws = FakeWebSocket()
    h.http_client = FakeHttpClient(FakeStreamResponse(200, [event(CREATED).decode(), end]))
    body = {"model": "gpt-5.4", "input": "synthetic"}
    await h._ws_http_fallback(
        ws, body, json.dumps({"type": "response.create", "response": body}), {}, "synthetic"
    )
    assert ws.closed and ws.sent_texts[0] == CREATED
    assert len(ws.sent_texts) == 2
    if end:
        assert ws.sent_texts[1] == DONE
    else:
        assert json.loads(ws.sent_texts[1])["type"] == "response.failed"


@pytest.mark.asyncio
async def test_vpn_binding_failure_before_headers():
    from headroom.proxy.vpn_transport import VPNBindingError

    p = proxy_fixture()
    p.http_client.send = AsyncMock(side_effect=VPNBindingError("synthetic"))
    status, body = await asgi_result(await open_responses_stream(p))
    assert p.http_client.send.await_count == 1 and not p._active_streams
    assert status == 502
    assert json.loads(body)["error"]["code"] == "vpn_binding_failed"
    assert b"synthetic" not in body
    p.metrics.record_failed.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("spec", ["2.3", "2.4"])
async def test_disconnect_during_response_start(spec):
    """Simulate an ASGI disconnect before the iterator's first __anext__."""
    from starlette.requests import ClientDisconnect

    p = proxy_fixture()

    class Source(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield event(DONE)

    upstream = httpx.Response(
        200,
        stream=Source(),
        headers={"content-type": "text/event-stream"},
        request=httpx.Request("POST", "https://test.invalid/v1/responses"),
    )
    p.http_client.send = AsyncMock(return_value=upstream)
    response = await open_responses_stream(p)
    started = asyncio.Event()

    async def send(msg):
        assert msg["type"] == "http.response.start"
        started.set()
        if spec == "2.4":
            raise OSError("synthetic disconnect")
        await asyncio.Event().wait()

    async def receive():
        await started.wait()
        return {"type": "http.disconnect"}

    try:
        try:
            await asyncio.wait_for(
                response({"type": "http", "asgi": {"spec_version": spec}}, receive, send), 2
            )
        except ClientDisconnect:
            assert spec == "2.4"
        assert upstream.is_closed and not p._active_streams
    finally:
        await upstream.aclose()
        p._cleanup_mid_turn_stream("one")


@pytest.mark.asyncio
async def test_fallback_split_multiline_sse_and_late_bytes():
    h = _make_handler()
    ws = FakeWebSocket()
    data = 'data:{"type":"response.completed",\r\ndata: "response":{"id":"synthetic"}}\r\n\r\n'
    h.http_client = FakeHttpClient(FakeStreamResponse(200, list(data + "data:garbage\n\n")))
    body = {"model": "gpt-5.4", "input": "synthetic"}
    await h._ws_http_fallback(
        ws, body, json.dumps({"type": "response.create", "response": body}), {}, "synthetic"
    )
    assert ws.closed
    assert [json.loads(x) for x in ws.sent_texts] == [json.loads(DONE)]


@pytest.mark.asyncio
async def test_terminal_releases_idle_connection_without_waiting_for_eof():
    class Idle(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield event(DONE)
            await asyncio.Event().wait()

    proxy = proxy_fixture()
    upstream = httpx.Response(
        200, stream=Idle(), request=httpx.Request("POST", "https://test.invalid/v1/responses")
    )
    proxy.http_client.send = AsyncMock(return_value=upstream)
    response = await open_responses_stream(proxy)
    assert await asyncio.wait_for(asgi_result(response), 0.5) == (200, event(DONE))
    assert upstream.is_closed and not proxy._active_streams
    proxy.metrics.record_request.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["response.failed", "response.cancelled", "error"])
async def test_ws_memory_never_marks_failed_turn_completed(kind):
    from tests.test_codex_ws_per_frame_memory import _MemoryHandler, _turn

    h = _DummyOpenAIHandler()
    h.memory_handler = _MemoryHandler()
    ws = _FakeWebSocket(frames=[_turn("synthetic")], hold_after_initial=True)
    end = json.dumps({"type": kind, "response": {"id": "synthetic"}})
    server = _FakeUpstream([CREATED, end])
    with patch.dict(sys.modules, {"websockets": _make_fake_websockets_module(server)}):
        await asyncio.wait_for(h.handle_openai_responses_ws(ws), 2)
    assert ws.sent_text == [CREATED, end]
    assert h.metrics.termination_causes == ["upstream_disconnect"]
    assert h.ws_sessions.active_count() == h.metrics.active_relay_tasks == 0


@pytest.mark.parametrize("saturated", [False, True])
def test_large_telemetry_keeps_stream_loop_free(monkeypatch, caplog, saturated):
    import threading
    from types import SimpleNamespace

    from fastapi.responses import Response
    from fastapi.testclient import TestClient

    import headroom.parser
    from tests.test_codex_responses_passthrough_bytes import _make_client

    app = _make_client(optimize=True)
    proxy = app.state.proxy
    threads = {}
    signals = []

    async def compress(body, **kwargs):
        threads["loop"] = threading.get_ident()
        return body, True, 101, [], None, 1100000, 1099500, 1000, {}

    def parse(messages, tokenizer):
        threads["parse"] = threading.get_ident()
        return None, None, SimpleNamespace(total=lambda: 42, to_dict=lambda: {"reread_tokens": 42})

    async def stream(*args, **kwargs):
        signals.append(kwargs["waste_signals"])
        return Response(event(DONE), media_type="text/event-stream")

    monkeypatch.setattr(proxy, "_compress_openai_responses_payload_in_executor", compress)
    monkeypatch.setattr(proxy, "_stream_response", stream)
    monkeypatch.setattr(headroom.parser, "parse_messages", parse)
    if saturated:
        monkeypatch.setattr(proxy, "_compression_pending_limit", 0)
    with TestClient(app) as client:
        r = client.post(
            "/v1/responses",
            headers={"authorization": "Bearer synthetic"},
            json={
                "model": "gpt-5.4",
                "stream": True,
                "input": [
                    {
                        "type": "function_call_output",
                        "call_id": "synthetic",
                        "output": "synthetic " * 110000,
                    }
                ],
            },
        )
    assert r.status_code == 200 and r.content == event(DONE)
    if saturated:
        assert signals == [None] and "parse" not in threads
        assert "phase=waste_signals" in caplog.text
    else:
        assert signals == [{"reread_tokens": 42}]
        assert threads["parse"] != threads["loop"]
