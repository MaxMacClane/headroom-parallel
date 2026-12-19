import asyncio
import json
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from fastapi import Request

from headroom.providers.codex.images import handle_chatgpt_codex_images
from tests.test_h2_stream_reset_retry import _good_stream_response, _mock_proxy
from tests.test_openai_codex_ws_lifecycle import (
    _DummyOpenAIHandler,
    _FakeUpstream,
    _FakeWebSocket,
    _first_frame,
    _make_fake_websockets_module,
)
from tests.test_proxy_streaming_request_logger import _build_proxy_with_real_logger
from tests.test_r5_responses_transport import open_responses_stream

PRIVATE_MARKER = "R8_SYNTHETIC_PRIVATE_MARKER"
COMPLETED = '{"type":"response.completed","response":{"id":"synthetic"}}'


@pytest.mark.parametrize("failure", [TimeoutError(), RuntimeError(PRIVATE_MARKER)])
def test_ws_upstream_failure_is_diagnosable_and_next_request_recovers(failure, caplog):
    async def exercise():
        handler = _DummyOpenAIHandler()
        for upstream, expected_code in (
            (_FakeUpstream([], raise_mid_stream=failure), 1011),
            (_FakeUpstream([COMPLETED]), 1000),
        ):
            ws = _FakeWebSocket(frames=[_first_frame()], hold_after_initial=True)
            connector = _make_fake_websockets_module(upstream)
            with patch.dict(sys.modules, {"websockets": connector}):
                await asyncio.wait_for(handler.handle_openai_responses_ws(ws), 2)
            assert handler.ws_sessions.active_count() == 0
            assert upstream.closed
            assert ws.close_code == expected_code
            assert len(upstream.sent) == 1
            if expected_code == 1011:
                assert len(ws.sent_text) == 1
                assert json.loads(ws.sent_text[0])["type"] == "response.failed"
            else:
                assert ws.sent_text == [COMPLETED]

    asyncio.run(exercise())
    assert f"phase=upstream_relay error={type(failure).__name__}" in caplog.text
    assert PRIVATE_MARKER not in caplog.text


def test_stream_read_failure_hides_exception_and_recovers(caplog):
    async def broken():
        yield b'data: {"type":"response.output_text.delta","delta":"prefix"}\n\n'
        raise httpx.ReadTimeout(PRIVATE_MARKER)

    async def exercise():
        proxy = _mock_proxy()
        proxy.config.request_timeout_seconds = 2
        first = _good_stream_response([])
        first.aiter_bytes = broken
        second = _good_stream_response([f"data: {COMPLETED}\n\n".encode()])
        proxy.http_client.send = AsyncMock(side_effect=[first, second])
        response = await open_responses_stream(proxy)
        data = b"".join([chunk async for chunk in response.body_iterator])
        assert data.count(b'"delta":"prefix"') == 1
        assert b"event: response.failed" in data
        assert PRIVATE_MARKER.encode() not in data
        first.aclose.assert_awaited_once()
        response = await open_responses_stream(proxy)
        assert COMPLETED.encode() in b"".join([c async for c in response.body_iterator])
        assert proxy.http_client.send.await_count == 2

    asyncio.run(exercise())
    assert PRIVATE_MARKER not in caplog.text
    assert "phase=read error=ReadTimeout" in caplog.text


def test_malformed_residual_sse_does_not_raise_during_cleanup(caplog):
    async def exercise():
        proxy = _build_proxy_with_real_logger(log_full_messages=False)
        proxy.config.request_timeout_seconds = 2
        proxy.config.retry_enabled = False
        wire = b'data: {"delta":"\xff'
        proxy.http_client.send = AsyncMock(
            side_effect=[
                _good_stream_response([wire]),
                _good_stream_response([f"data: {COMPLETED}\n\n".encode()]),
            ]
        )
        response = await open_responses_stream(proxy)
        delivered = b"".join([c async for c in response.body_iterator])
        assert delivered.startswith(b"event: response.failed")
        assert wire not in delivered
        proxy.metrics.record_failed.assert_awaited_once()
        proxy.metrics.record_request.assert_not_awaited()
        response = await open_responses_stream(proxy)
        assert COMPLETED.encode() in b"".join([c async for c in response.body_iterator])

    asyncio.run(exercise())
    assert "phase=finalize error=UnicodeDecodeError" in caplog.text


def image_request(*, disconnected=False):
    async def receive():
        if disconnected:
            return {"type": "http.disconnect"}
        return {"type": "http.request", "body": b'{"prompt":"synthetic"}', "more_body": False}

    return Request(
        {
            "type": "http",
            "method": "POST",
            "path": "/v1/images/generations",
            "query_string": b"",
            "headers": [(b"authorization", b"Bearer synthetic"), (b"chatgpt-account-id", b"test")],
            "state": {"headroom_inbound_id": "inbound-test"},
        },
        receive,
    )


def test_image_failure_logs_only_phase_and_class_and_recovers(caplog):
    async def exercise():
        client = AsyncMock()
        client.request.side_effect = [
            httpx.ReadTimeout(PRIVATE_MARKER),
            httpx.Response(200, content=b'{"data":[]}'),
        ]
        result = await handle_chatgpt_codex_images(client, image_request(), "generations")
        assert result.status_code == 502
        assert PRIVATE_MARKER.encode() not in result.body
        result = await handle_chatgpt_codex_images(client, image_request(), "generations")
        assert result.status_code == 200
        assert client.request.await_count == 2

    asyncio.run(exercise())
    assert "inbound-test" in caplog.text
    assert "phase=read error=ReadTimeout" in caplog.text
    assert PRIVATE_MARKER not in caplog.text


def test_image_disconnect_during_upload_skips_upstream():
    async def exercise():
        client = AsyncMock()
        result = await handle_chatgpt_codex_images(
            client,
            image_request(disconnected=True),
            "generations",
        )
        assert result.status_code == 204
        client.request.assert_not_awaited()

    asyncio.run(exercise())


def test_ws_failure_after_first_completed_turn_reports_pending_second_turn(caplog):
    class ConnectionClosedError(Exception):
        rcvd = SimpleNamespace(code=1012, reason=PRIVATE_MARKER)

    async def exercise():
        second_sent = asyncio.Event()
        initial_completed = asyncio.Event()

        class MultiTurnUpstream(_FakeUpstream):
            async def _iter(self):
                yield COMPLETED
                initial_completed.set()
                await second_sent.wait()
                raise ConnectionClosedError(PRIVATE_MARKER)

            async def send(self, text):
                await super().send(text)
                if len(self.sent) == 2:
                    second_sent.set()

        class MultiTurnClient(_FakeWebSocket):
            async def receive_text(self):
                if len(self._frames) == 1:
                    await initial_completed.wait()
                return await super().receive_text()

        handler = _DummyOpenAIHandler()
        upstream = MultiTurnUpstream([])
        ws = MultiTurnClient(frames=[_first_frame(), _first_frame()], hold_after_initial=True)
        with patch.dict(sys.modules, {"websockets": _make_fake_websockets_module(upstream)}):
            await asyncio.wait_for(handler.handle_openai_responses_ws(ws), 2)
        assert ws.sent_text[0] == COMPLETED
        assert json.loads(ws.sent_text[1])["type"] == "response.failed"
        assert ws.close_code == 1011
        assert handler.ws_sessions.active_count() == 0

    asyncio.run(exercise())
    assert "upstream_close_code=1012" in caplog.text
    assert PRIVATE_MARKER not in caplog.text
