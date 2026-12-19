import asyncio
import json
import socket
import ssl
import sys
from unittest.mock import AsyncMock, MagicMock, patch

import httpcore
import httpx
import pytest
from h2.errors import ErrorCodes
from h2.events import StreamReset

from headroom.proxy.transport_retry import can_retry_responses_post, transport_phase
from tests.test_h2_stream_reset_retry import _good_stream_response, _mock_proxy
from tests.test_openai_codex_ws_lifecycle import (
    HandshakeRejected,
    _DummyOpenAIHandler,
    _FakeWebSocket,
    _first_frame,
    _make_fake_websockets_module,
)
from tests.test_ws_http_fallback import FakeStreamResponse, FakeWebSocket, _make_handler


def h2_reset(code):
    event = StreamReset(stream_id=1)
    event.error_code = code
    error = httpx.RemoteProtocolError("synthetic reset")
    error.__cause__ = httpcore.RemoteProtocolError(event)
    return error


@pytest.mark.parametrize(
    ("source", "phase", "retryable"),
    [
        (ssl.SSLCertVerificationError("synthetic"), "tls", False),
        (socket.gaierror(socket.EAI_NONAME, "synthetic"), "dns", False),
        (socket.gaierror(socket.EAI_AGAIN, "synthetic"), "dns", True),
        (ConnectionRefusedError("synthetic"), "connect", True),
    ],
)
def test_connect_classification_uses_error_chain(source, phase, retryable):
    error = httpx.ConnectError("synthetic")
    error.__cause__ = source
    assert transport_phase(error, "headers") == phase
    assert can_retry_responses_post(error) is retryable


@pytest.mark.parametrize(
    "status, attempts, fallback_calls", [(401, 1, 0), (403, 1, 1), (503, 3, 1)]
)
def test_ws_handshake_retries_or_falls_back(status, attempts, fallback_calls):
    async def exercise():
        calls = []
        connector = _make_fake_websockets_module(
            None,
            connect_error=HandshakeRejected(status),
            connect_calls=calls,
        )
        handler = _DummyOpenAIHandler()
        handler.config.retry_max_attempts = 3
        handler._ws_http_fallback = AsyncMock()
        client = _FakeWebSocket(frames=[_first_frame()])
        with patch.dict(sys.modules, {"websockets": connector}):
            await handler.handle_openai_responses_ws(client)
        assert len(calls) == attempts
        assert handler._ws_http_fallback.await_count == fallback_calls
        if not fallback_calls:
            assert client.close_code == 1011

    asyncio.run(exercise())


async def open_responses_stream(proxy, path="/v1/responses"):
    return await proxy._stream_response(
        url="https://test.invalid" + path,
        headers={},
        body={"model": "gpt-5.4", "input": "synthetic", "stream": True},
        provider="openai",
        model="gpt-5.4",
        request_id="r5",
        original_tokens=10,
        optimized_tokens=10,
        tokens_saved=0,
        transforms_applied=[],
        tags={},
        optimization_latency=0,
        session_key="one",
    )


@pytest.mark.parametrize(
    ("error", "retry"),
    [
        (httpx.ReadTimeout("before headers"), False),
        (httpx.WriteError("partial write"), False),
        (h2_reset(ErrorCodes.CANCEL), False),
        (h2_reset(ErrorCodes.REFUSED_STREAM), True),
        (httpx.ConnectTimeout("before send"), True),
    ],
)
def test_stream_replays_only_known_unprocessed_requests(error, retry):
    async def exercise():
        proxy = _mock_proxy()
        proxy.metrics = AsyncMock()
        del proxy._parse_sse_usage_from_buffer  # Exercise the real terminal detector.
        good = _good_stream_response([b'data: {"type":"response.completed"}\n\n'])
        proxy.http_client.send = AsyncMock(side_effect=[error, good])
        initial = await open_responses_stream(proxy)
        if retry:
            body = b"".join([chunk async for chunk in initial.body_iterator])
        else:
            assert initial.status_code == (504 if isinstance(error, httpx.ReadTimeout) else 502)
            body = initial.body
            assert json.loads(body)["error"]["code"]
            proxy.metrics.record_failed.assert_awaited_once()
        assert proxy.http_client.send.await_count == (2 if retry else 1)
        assert (b"response.completed" in body) is retry
        if not retry:
            recovered = await open_responses_stream(proxy)
            delivered = b"".join([chunk async for chunk in recovered.body_iterator])
            assert b"response.completed" in delivered and b"response.failed" not in delivered
            assert proxy.http_client.send.await_count == 2

    asyncio.run(exercise())


@pytest.mark.parametrize("error", [httpx.ReadError("synthetic"), httpx.ConnectError("synthetic")])
def test_http_fallback_never_replays_after_headers(error):
    class BrokenStream(FakeStreamResponse):
        async def aiter_text(self):
            yield 'data: {"type":"response.output_text.delta","delta":"first"}\n\n'
            raise error

    handler = _make_handler()
    ws = FakeWebSocket()
    handler.http_client = MagicMock()
    handler.http_client.stream.return_value = BrokenStream(200)
    asyncio.run(handler._ws_http_fallback(ws, {"input": "synthetic"}, "{}", {}, "r5"))
    assert handler.http_client.stream.call_count == 1
    assert [json.loads(event)["type"] for event in ws.sent_texts] == [
        "response.output_text.delta",
        "response.failed",
    ]
    assert ws.closed


def test_cancelled_http_fallback_closes_upstream_without_replay():
    entered = asyncio.Event()
    closed = asyncio.Event()

    class IdleStream(FakeStreamResponse):
        async def aiter_text(self):
            entered.set()
            await asyncio.Event().wait()
            yield ""

        async def __aexit__(self, *args):
            closed.set()

    async def exercise():
        handler = _make_handler()
        ws = FakeWebSocket()
        handler.http_client = MagicMock()
        handler.http_client.stream.return_value = IdleStream(200)
        task = asyncio.create_task(
            handler._ws_http_fallback(ws, {"input": "synthetic"}, "{}", {}, "r5")
        )
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert closed.is_set()
        assert handler.http_client.stream.call_count == 1
        assert ws.closed

    asyncio.run(exercise())


def test_responses_nonstream_503_is_forwarded_without_replaying():
    async def exercise():
        proxy = _mock_proxy()
        upstream = httpx.Response(503, json={"error": "synthetic"})
        proxy.http_client.post = AsyncMock(return_value=upstream)
        response = await proxy._retry_request(
            "POST",
            "https://test.invalid/v1/responses",
            {},
            {},
            forwarder_name="openai_responses",
        )
        assert response is upstream
        assert proxy.http_client.post.await_count == 1

    asyncio.run(exercise())


def test_stale_http2_pool_connection_recovers_on_next_request():
    from h2.config import H2Configuration
    from h2.connection import H2Connection
    from h2.events import StreamEnded

    accepted = []
    network_connections = []

    class UpstreamStream(httpcore.AsyncNetworkStream):
        def __init__(self, connection_id):
            self.connection_id = connection_id
            self.peer = H2Connection(config=H2Configuration(client_side=False))
            self.peer.initiate_connection()
            self.failed = False

        async def start_tls(self, ssl_context, server_hostname=None, timeout=None):
            assert server_hostname == "test.invalid"
            return self

        def get_extra_info(self, info):
            if info == "ssl_object":
                from types import SimpleNamespace

                return SimpleNamespace(selected_alpn_protocol=lambda: "h2")
            return None

        async def read(self, max_bytes, timeout=None):
            if self.failed:
                raise httpcore.ReadError("synthetic socket close before headers")
            return self.peer.data_to_send(max_bytes)

        async def write(self, buffer, timeout=None):
            for event in self.peer.receive_data(buffer):
                if not isinstance(event, StreamEnded):
                    continue
                accepted.append((self.connection_id, event.stream_id))
                if self.connection_id == 1 and len(accepted) == 2:
                    # The server accepted a complete POST before the shared
                    # connection failed. The proxy must not submit it again.
                    self.failed = True
                    continue
                self.peer.send_headers(
                    event.stream_id,
                    [
                        (":status", "200"),
                        ("content-type", "text/event-stream"),
                    ],
                )
                self.peer.send_data(
                    event.stream_id,
                    b'data: {"type":"response.completed"}\n\n',
                    end_stream=True,
                )

        async def aclose(self):
            pass

    class Network(httpcore.AsyncNetworkBackend):
        async def connect_tcp(
            self, host, port, timeout=None, local_address=None, socket_options=None
        ):
            upstream = UpstreamStream(len(network_connections) + 1)
            network_connections.append(upstream)
            return upstream

    async def exercise():
        proxy = _mock_proxy()
        proxy.metrics = AsyncMock()
        del proxy._parse_sse_usage_from_buffer
        proxy.config.request_timeout_seconds = 2
        transport = httpx.AsyncHTTPTransport(http2=True)
        transport._pool = httpcore.AsyncConnectionPool(http2=True, network_backend=Network())
        async with httpx.AsyncClient(transport=transport) as client:
            proxy.http_client = client
            for expected in (b"response.completed", b"connection_error", b"response.completed"):
                response = await open_responses_stream(proxy)
                if expected == b"connection_error":
                    assert response.status_code == 502
                    payload = response.body
                else:
                    payload = b"".join([part async for part in response.body_iterator])
                assert expected in payload
        assert accepted == [(1, 1), (1, 3), (2, 1)]
        assert len(network_connections) == 2

    asyncio.run(exercise())


def test_stream_disconnect_delivers_prefix_once_then_error():
    async def broken():
        yield b'data: {"type":"response.output_text.delta","delta":"prefix"}\n\n'
        raise httpx.ReadError("synthetic stream break")

    async def exercise():
        proxy = _mock_proxy()
        proxy.metrics = AsyncMock()
        del proxy._parse_sse_usage_from_buffer
        proxy.config.request_timeout_seconds = 2
        upstream = _good_stream_response([])
        upstream.aiter_bytes = broken
        proxy.http_client.send = AsyncMock(return_value=upstream)
        response = await open_responses_stream(proxy)
        content = b"".join([part async for part in response.body_iterator])
        assert content.count(b'"delta":"prefix"') == 1
        assert b"event: response.failed" in content
        assert proxy.http_client.send.await_count == 1

    asyncio.run(exercise())


def test_fallback_retry_exhaustion_is_bounded():
    handler = _make_handler()
    websocket = FakeWebSocket()
    handler.http_client = MagicMock()
    handler.http_client.stream.side_effect = httpx.ConnectTimeout("synthetic")
    asyncio.run(handler._ws_http_fallback(websocket, {"input": "synthetic"}, "{}", {}, "r5"))
    assert handler.http_client.stream.call_count == 3
    assert len(websocket.sent_texts) == 1
    assert websocket.closed


def test_ws_403_http_403_stops_after_one_request_per_transport():
    async def exercise():
        connections = []
        connector = _make_fake_websockets_module(
            None,
            connect_error=HandshakeRejected(403),
            connect_calls=connections,
        )
        handler = _DummyOpenAIHandler()
        handler.config.retry_max_attempts = 3
        handler.http_client = MagicMock()
        handler.http_client.stream.return_value = FakeStreamResponse(403)
        client = _FakeWebSocket(frames=[_first_frame()])
        with patch.dict(sys.modules, {"websockets": connector}):
            await handler.handle_openai_responses_ws(client)
        assert len(connections) == 1
        assert handler.http_client.stream.call_count == 1

    asyncio.run(exercise())
