import asyncio
from types import SimpleNamespace

import httpcore
import httpx
import pytest

from headroom.proxy import vpn_transport
from headroom.proxy.amnezia_session import AmneziaSession
from tests.test_ws_http_fallback import FakeWebSocket, _make_handler


@pytest.fixture
def tunnel(monkeypatch):
    current = SimpleNamespace(session=AmneziaSession("utun4", 19, 3, 35858403))
    monkeypatch.setattr(vpn_transport, "find_amnezia_session", lambda: current.session)
    return current


@pytest.mark.parametrize("http2", [False, True])
def test_http_and_fallback_use_new_session(tunnel, monkeypatch, http2):
    dialed = []
    written = []
    closed = []

    class Stream(httpcore.AsyncNetworkStream):
        def __init__(self, connector):
            self.connector = connector

        async def read(self, max_bytes, timeout=None):
            self.connector.check_interface()
            content = b'data: {"type":"response.completed"}\n\n'
            return (
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: "
                + str(len(content)).encode()
                + b"\r\n\r\n"
                + content
            )

        async def write(self, buffer, timeout=None):
            self.connector.check_interface()
            written.append(self.connector.session.inode)

        async def start_tls(self, ssl_context, server_hostname=None, timeout=None):
            self.connector.check_interface()
            return self

        async def aclose(self):
            closed.append(self.connector.session.inode)

        def get_extra_info(self, info):
            return None

    async def dial(self, host, port, **kwargs):
        self.connector.check_interface()
        dialed.append(self.connector.session.inode)
        return Stream(self.connector)

    monkeypatch.setattr(vpn_transport.VPNNetworkBackend, "connect_tcp", dial)

    async def exercise():
        transport = vpn_transport.VPNHTTPTransport(
            vpn_transport.VPNSocketConnector("auto"),
            verify=True,
            http2=http2,
            limits=httpx.Limits(),
        )
        async with httpx.AsyncClient(transport=transport, trust_env=False) as client:
            assert (await client.get("https://test.invalid")).status_code == 200
            tunnel.session = None
            with pytest.raises(vpn_transport.VPNBindingError, match="No unique"):
                await client.get("https://test.invalid")
            assert dialed == [35858403]
            assert 35858403 in closed
            tunnel.session = AmneziaSession("utun4", 19, 3, 36140322)
            handler = _make_handler()
            handler.http_client = client
            websocket = FakeWebSocket()
            await handler._ws_http_fallback(websocket, {"input": "synthetic"}, "{}", {}, "r1")
            assert any("response.completed" in message for message in websocket.sent_texts)
        assert dialed == [35858403, 36140322]
        assert set(written) == {35858403, 36140322}

    asyncio.run(exercise())


def test_watchdog_aborts_old_websocket_after_same_interface_reconnect(tunnel):
    connector = vpn_transport.VPNSocketConnector("auto")
    pinned = connector.pin()
    aborted = []

    async def exercise():
        upstream = SimpleNamespace(transport=SimpleNamespace(abort=lambda: aborted.append(True)))
        watchdog = asyncio.create_task(
            vpn_transport.close_websocket_when_vpn_changes(upstream, pinned)
        )
        await asyncio.sleep(0)
        assert not aborted
        tunnel.session = AmneziaSession("utun4", 19, 3, 36140322)
        await asyncio.wait_for(watchdog, timeout=1)
        assert aborted == [True]
        assert connector.pin().session == tunnel.session
        with pytest.raises(vpn_transport.VPNBindingError, match="session has changed"):
            pinned.check_interface()

    asyncio.run(exercise())
