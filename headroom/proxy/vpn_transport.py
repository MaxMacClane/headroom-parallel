"""Opt-in macOS socket binding for an explicitly selected tunnel."""

import asyncio
import re
import socket
import sys

import anyio
import httpcore
import httpx
from httpcore._backends.anyio import AnyIOBackend, AnyIOStream

from headroom.proxy.amnezia_session import AmneziaSession, find_amnezia_session


class VPNBindingError(RuntimeError):
    """The selected tunnel cannot be used for a protected connection."""


class VPNSocketConnector:
    def __init__(self, interface: str, session: AmneziaSession | None = None):
        if sys.platform != "darwin" or (
            interface != "auto" and re.fullmatch(r"utun[0-9]+", interface) is None
        ):
            raise VPNBindingError("A macOS utun interface or auto is required")
        self.interface = interface
        self.session = session
        self.index = (
            session.index
            if session is not None
            else (0 if interface == "auto" else self._interface_index())
        )

    def pin(self) -> "VPNSocketConnector":
        if self.interface != "auto":
            return self
        session = find_amnezia_session()
        if session is None:
            raise VPNBindingError("No unique active AmneziaWG tunnel")
        return VPNSocketConnector(session.interface, session)

    def _interface_index(self) -> int:
        try:
            return socket.if_nametoindex(self.interface)
        except OSError:
            raise VPNBindingError("The selected VPN interface is unavailable") from None

    def check_interface(self) -> None:
        if self.session is not None:
            if find_amnezia_session() != self.session:
                raise VPNBindingError("The AmneziaWG session has changed")
            return
        if self.interface == "auto" or self._interface_index() != self.index:
            raise VPNBindingError("The selected VPN interface has changed")

    async def connect(self, host: str, port: int, timeout: float | None) -> socket.socket:
        loop = asyncio.get_running_loop()
        with anyio.fail_after(timeout):
            self.check_interface()
            addresses = await loop.getaddrinfo(
                host, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP
            )
            last_error = None
            for family, sock_type, proto, _, address in addresses:
                if family not in (socket.AF_INET, socket.AF_INET6):
                    continue
                level, option = (
                    (socket.IPPROTO_IP, 25)  # Darwin IP_BOUND_IF
                    if family == socket.AF_INET
                    else (socket.IPPROTO_IPV6, 125)  # Darwin IPV6_BOUND_IF
                )
                self.check_interface()
                sock = socket.socket(family, sock_type, proto)
                try:
                    sock.setblocking(False)
                    try:
                        sock.setsockopt(level, option, self.index)
                    except OSError:
                        raise VPNBindingError(
                            "Could not bind socket to the VPN interface"
                        ) from None
                    await loop.sock_connect(sock, address)
                    self.check_interface()
                except OSError as error:
                    last_error = error
                    sock.close()
                except BaseException:
                    sock.close()
                    raise
                else:
                    return sock
            raise OSError("Could not connect through the selected VPN interface") from last_error


class VPNSessionStream(httpcore.AsyncNetworkStream):
    """Guard reads, writes and TLS on sockets pinned to a specific VPN session."""

    def __init__(self, stream, connector):
        self.stream = stream
        self.connector = connector

    async def read(self, max_bytes, timeout=None):
        self.connector.check_interface()
        result = await self.stream.read(max_bytes, timeout)
        self.connector.check_interface()
        return result

    async def write(self, buffer, timeout=None):
        self.connector.check_interface()
        await self.stream.write(buffer, timeout)

    async def start_tls(self, ssl_context, server_hostname=None, timeout=None):
        self.connector.check_interface()
        stream = await self.stream.start_tls(ssl_context, server_hostname, timeout)
        try:
            self.connector.check_interface()
        except VPNBindingError:
            await stream.aclose()
            raise
        return VPNSessionStream(stream, self.connector)

    async def aclose(self):
        await self.stream.aclose()

    def get_extra_info(self, info):
        return self.stream.get_extra_info(info)


class VPNNetworkBackend(AnyIOBackend):
    def __init__(self, connector: VPNSocketConnector):
        self.connector = connector

    async def connect_tcp(
        self,
        host,
        port,
        timeout=None,
        local_address=None,
        socket_options=None,
    ):
        if local_address is not None or socket_options:
            raise VPNBindingError("Additional TCP binding options are unsupported")
        try:
            sock = await self.connector.connect(host, port, timeout)
        except TimeoutError:
            raise httpcore.ConnectTimeout("VPN TCP connection timed out") from None
        except OSError as error:
            raise httpcore.ConnectError("VPN TCP connection failed") from error
        try:
            stream = await anyio.abc.SocketStream.from_socket(sock)
        except BaseException:
            sock.close()
            raise
        return VPNSessionStream(AnyIOStream(stream), self.connector)

    async def connect_unix_socket(self, *args, **kwargs):
        raise VPNBindingError("Unix sockets are unsupported for VPN connections")


class VPNHTTPTransport(httpx.AsyncHTTPTransport):
    def __init__(self, connector, *, verify, http2, limits):
        self.connector = connector
        self._ssl_context = httpx.create_ssl_context(verify=verify)
        self._http2 = http2
        self._max_connections = limits.max_connections
        self._pool_lock = asyncio.Lock()
        self._session = None
        self._pool = self._new_pool(connector)

    def _new_pool(self, connector):
        # HTTPX doesn't expose network_backend on AsyncHTTPTransport.
        return httpcore.AsyncConnectionPool(
            ssl_context=self._ssl_context,
            http2=self._http2,
            max_connections=self._max_connections,
            max_keepalive_connections=0,
            network_backend=VPNNetworkBackend(connector),
        )

    async def handle_async_request(self, request):
        async with self._pool_lock:
            try:
                connector = self.connector.pin()
                connector.check_interface()
            except VPNBindingError:
                # Drop idle connections and abort existing HTTP streams when
                # no eligible VPN session remains.
                with anyio.CancelScope(shield=True):
                    await self._pool.aclose()
                self._session = None
                raise
            if connector.session != self._session:
                with anyio.CancelScope(shield=True):
                    await self._pool.aclose()
                self._pool = self._new_pool(connector)
                self._session = connector.session
        return await super().handle_async_request(request)


async def close_websocket_when_vpn_changes(upstream, connector) -> None:
    """Abort a socket from the previous generation, including idle relays."""
    while True:
        try:
            connector.check_interface()
        except VPNBindingError:
            upstream.transport.abort()
            return
        await asyncio.sleep(0.25)
