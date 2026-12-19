"""Isolated checks for opt-in VPN transport. No external socket connections."""

import ast
import asyncio
import logging
import socket
import anyio
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse

import httpx
import pytest

from headroom.proxy import transport_retry as vpn_retry
from headroom.proxy import vpn_transport as vpn
from tests.test_ws_http_fallback import FakeStreamResponse, FakeWebSocket, _make_handler


@pytest.mark.parametrize(
    "family,level,option,address",
    [
        (socket.AF_INET, socket.IPPROTO_IP, 25, ("192.0.2.1", 443)),
        (socket.AF_INET6, socket.IPPROTO_IPV6, 125, ("2001:db8::1", 443, 0, 0)),
    ],
)
@pytest.mark.parametrize("bind_fails", [False, True])
def test_connect_binds_before_connect(monkeypatch, family, level, option, address, bind_fails):
    calls = []
    fake = SimpleNamespace(setblocking=lambda _: None, close=lambda: calls.append("closed"))

    def bind(actual_level, actual_option, index):
        assert (actual_level, actual_option, index) == (level, option, 19)
        calls.append("bind")
        if bind_fails:
            raise OSError("synthetic binding failure")

    fake.setsockopt = bind
    monkeypatch.setattr(socket, "if_nametoindex", lambda _: 19)

    async def execute():
        loop = asyncio.get_running_loop()

        async def resolve(*args, **kwargs):
            return [(family, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", address)]

        async def connect(sock, target):
            assert sock is fake and target == address
            calls.append("connect")

        monkeypatch.setattr(loop, "getaddrinfo", resolve)
        monkeypatch.setattr(loop, "sock_connect", connect)
        with monkeypatch.context() as patches:
            patches.setattr(socket, "socket", lambda *_: fake)
            connector = vpn.VPNSocketConnector("utun42")
            if bind_fails:
                with pytest.raises(vpn.VPNBindingError, match="Could not bind"):
                    await connector.connect("test.invalid", 443, 1)
            else:
                assert await connector.connect("test.invalid", 443, 1) is fake

    asyncio.run(execute())
    assert calls == (["bind", "closed"] if bind_fails else ["bind", "connect"])


@pytest.mark.parametrize("http2", [False, True])
def test_http_and_fallback_refuse_missing_interface(monkeypatch, http2):
    monkeypatch.setattr(socket, "if_nametoindex", lambda _: 19)
    connector = vpn.VPNSocketConnector("utun42")
    dial_attempts = []

    async def denied_connect(*args):
        dial_attempts.append("connect")
        raise AssertionError("missing tunnel must fail before connect")

    monkeypatch.setattr(connector, "connect", denied_connect)

    def missing(_):
        raise OSError("not present")

    monkeypatch.setattr(socket, "if_nametoindex", missing)

    async def execute():
        transport = vpn.VPNHTTPTransport(connector, verify=True, http2=http2, limits=httpx.Limits())
        async with httpx.AsyncClient(transport=transport, trust_env=False) as client:
            with pytest.raises(vpn.VPNBindingError, match="unavailable"):
                await client.get("https://test.invalid")
            handler = _make_handler()
            handler.http_client = client
            websocket = FakeWebSocket()
            await handler._ws_http_fallback(websocket, {"input": "synthetic"}, "{}", {}, "r1")
            assert len(websocket.sent_texts) == 1
            assert "VPNBindingError" in websocket.sent_texts[0]

    asyncio.run(execute())
    assert dial_attempts == []


def ws_connection_loop():
    """Run the actual dial loop with synthetic external endpoints."""
    path = Path(__file__).resolve().parents[1] / "headroom/proxy/handlers/openai.py"
    tree = ast.parse(path.read_text())
    loop = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.For)
        and isinstance(node.target, ast.Name)
        and node.target.id == "ws_attempt"
    )
    scope = {
        "asyncio": asyncio,
        "logging": logging,
        "logger": logging.getLogger("ws.synthetic"),
        "anyio": anyio,
        "can_retry_ws_handshake": vpn_retry.can_retry_ws_handshake,
        "transport_phase": vpn_retry.transport_phase,
        "ws_status": vpn_retry.ws_status,
        "urlparse": urlparse,
        "time": SimpleNamespace(perf_counter=lambda: 1),
        "jitter_delay_ms": lambda *_: 0,
    }
    func = ast.parse(
        "async def run(self, websockets, upstream_url, vpn_connector):\n"
        "    upstream_headers, client_subprotocols = {}, []\n"
        "    use_ssl, request_id, ws_connect_attempts = True, 'r1', 3\n"
        "    _upstream_connect_recorded = True\n"
        "    _upstream_connect_started = 0\n"
        "    ws_connect_deadline = 30\n"
    ).body[0]
    func.body.append(loop)
    exec(
        compile(
            ast.fix_missing_locations(ast.Module(body=[func], type_ignores=[])), str(path), "exec"
        ),
        scope,
    )
    return scope["run"]


@pytest.mark.parametrize("status,expected", [(403, 1), (503, 3)])
def test_websocket_retries_and_closes_bound_socket(status, expected):
    steps = []

    class Rejected(Exception):
        def __init__(self):
            self.response = SimpleNamespace(status_code=status)

    async def bind(host, port, timeout):
        assert (host, port, timeout) == ("test.invalid", 443, 1)
        steps.append("bind")
        return SimpleNamespace(close=lambda: steps.append("close"))

    async def upgrade(url, *, sock, **kwargs):
        assert sock is not None
        steps.append("upgrade")
        raise Rejected()

    config = SimpleNamespace(connect_timeout_seconds=1, retry_base_delay_ms=0, retry_max_delay_ms=0)
    asyncio.run(
        ws_connection_loop()(
            SimpleNamespace(config=config),
            SimpleNamespace(connect=upgrade),
            "wss://test.invalid",
            SimpleNamespace(pin=lambda: SimpleNamespace(connect=bind, session=None)),
        )
    )
    assert steps == ["bind", "upgrade", "close"] * expected


def test_websocket_skips_upgrade_when_bind_denied():
    async def deny(*_):
        raise vpn.VPNBindingError("synthetic binding refusal")

    async def upgrade(*args, **kwargs):
        raise AssertionError("must not send an upgrade after binding failure")

    config = SimpleNamespace(connect_timeout_seconds=1)
    asyncio.run(
        ws_connection_loop()(
            SimpleNamespace(config=config),
            SimpleNamespace(connect=upgrade),
            "wss://test.invalid",
            SimpleNamespace(pin=lambda: SimpleNamespace(connect=deny, session=None)),
        )
    )


def test_fallback_does_not_read_or_log_error_body(caplog):
    class Response403(FakeStreamResponse):
        async def aiter_bytes(self):
            raise AssertionError("upstream response body should never be read")
            yield b""

    count = []
    handler = _make_handler()
    websocket = FakeWebSocket()

    def stream(*args, **kwargs):
        count.append("request")
        return Response403(403)

    handler.http_client = SimpleNamespace(stream=stream)
    asyncio.run(handler._ws_http_fallback(websocket, {"input": "synthetic"}, "{}", {}, "r1"))
    assert count == ["request"]
    assert "403" in websocket.sent_texts[0]
    assert "[r1] WS→HTTP fallback got 403 (attempt=1)" in caplog.text


def test_cancelled_compression_leaves_queue_without_releasing_worker():
    import threading

    from tests.test_proxy_compression_executor import _make_proxy

    proxy = _make_proxy(1)
    started = threading.Event()
    release = threading.Event()

    def occupy():
        started.set()
        assert release.wait(3)
        return "first"

    async def exercise():
        running = asyncio.create_task(proxy._run_compression_in_executor(occupy, timeout=2))
        try:
            assert await asyncio.to_thread(started.wait, 1)
            waiting = asyncio.create_task(
                proxy._run_compression_in_executor(
                    lambda: pytest.fail("job was cancelled"), timeout=2
                )
            )
            await asyncio.sleep(0)
            assert proxy._compression_queued == 1
            waiting.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiting
            assert proxy._compression_queued == 0
            assert proxy._compression_queue_timeouts == 0
            assert proxy._compression_in_flight == 1
        finally:
            release.set()
            assert await running == "first"
        assert await proxy._run_compression_in_executor(lambda: "next", timeout=1) == "next"
        assert proxy._compression_queued == proxy._compression_in_flight == 0

    try:
        asyncio.run(exercise())
    finally:
        proxy._compression_executor.shutdown(wait=True)
        proxy._background_compression_executor.shutdown(wait=True)
