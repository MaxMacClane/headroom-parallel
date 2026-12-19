"""Classify response-transport failures without logging exception messages."""

import asyncio
import socket
import ssl
from collections.abc import Iterator

import httpx


def _causes(error: BaseException) -> Iterator[BaseException]:
    seen = set()
    while id(error) not in seen:
        seen.add(id(error))
        yield error
        cause = error.__cause__
        if cause is None:
            return
        error = cause


def transport_phase(error: BaseException, default: str) -> str:
    for cause in _causes(error):
        if isinstance(cause, socket.gaierror):
            return "dns"
        if isinstance(cause, ssl.SSLError):
            return "tls"
    if isinstance(error, httpx.PoolTimeout):
        return "pool"
    if isinstance(error, (httpx.ConnectError, httpx.ConnectTimeout)):
        return "connect"
    if isinstance(error, (httpx.ReadError, httpx.ReadTimeout)):
        return "read"
    if isinstance(error, (httpx.WriteError, httpx.WriteTimeout)):
        return "write"
    if isinstance(error, httpx.ProtocolError):
        return "protocol"
    return default


def _temporary_connect_failure(error: BaseException) -> bool:
    for cause in _causes(error):
        if isinstance(cause, ssl.SSLError):
            return False
        if isinstance(cause, socket.gaierror):
            return cause.errno == socket.EAI_AGAIN
    return True


def can_retry_responses_post(error: httpx.TransportError) -> bool:
    """Retry only when the transport can show the POST was not processed."""
    if isinstance(error, (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)):
        return _temporary_connect_failure(error)
    if isinstance(error, httpx.RemoteProtocolError):
        try:
            from h2.errors import ErrorCodes
            from h2.events import StreamReset
        except ImportError:
            return False
        return any(
            cause.args
            and isinstance(cause.args[0], StreamReset)
            and cause.args[0].error_code == ErrorCodes.REFUSED_STREAM
            for cause in _causes(error)
        )
    return False


def ws_status(error: BaseException) -> int | None:
    status = getattr(getattr(error, "response", None), "status_code", None)
    if not isinstance(status, int):
        status = getattr(error, "status_code", None)
    return status if isinstance(status, int) else None


def can_retry_ws_handshake(error: BaseException) -> bool:
    status = ws_status(error)
    if status is not None:
        return status in {408, 500, 502, 503, 504}
    return isinstance(
        error, (OSError, TimeoutError, asyncio.TimeoutError, EOFError)
    ) and _temporary_connect_failure(error)


def can_fallback_from_ws(error: BaseException) -> bool:
    status = ws_status(error)
    # A 403 on the upgrade may be WS-specific. One HTTP fallback operation
    # can establish whether the HTTP endpoint also rejects the request.
    return status in {400, 403, 405, 426, 429} or can_retry_ws_handshake(error)
