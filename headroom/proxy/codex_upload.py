"""Opt-in wire compression of the final ChatGPT Responses JSON."""

from __future__ import annotations

import asyncio
import logging
import time

logger = logging.getLogger("headroom.proxy")
SLOW_MIN_BYTES = 64 * 1024
FAST_MIN_BYTES = 128 * 1024
MAX_BYTES = 64 * 1024**2
SAMPLE_BYTES = 256 * 1024
COLD_MBPS = 100.0


def update_rate(previous: float | None, size: int, seconds: float) -> float | None:
    """Estimate local HTTP body write throughput. Ignore small buffered writes."""
    if size < SAMPLE_BYTES or seconds <= 0:
        return previous
    mbps = size * 8 / (seconds * 1_000_000)
    return mbps if previous is None else 0.75 * previous + 0.25 * mbps


def worthwhile(size: int, wire: int, mbps: float, elapsed_ms: float) -> bool:
    # Require at least 20% fewer bytes and 1 ms net gain including queue time.
    saved = size - wire
    return saved * 5 >= size and saved * 8 >= (elapsed_ms + 1) * mbps * 1000


def _candidate(data: bytes) -> bytes | None:
    import zstandard

    codec = zstandard.ZstdCompressor(level=1)
    if len(data) >= SAMPLE_BYTES:
        middle = len(data) // 2
        sample = data[:4096] + data[middle : middle + 4096] + data[-4096:]
        if len(codec.compress(sample)) * 5 > len(sample) * 4:
            return None
    return codec.compress(data)


async def encode_upload(data: bytes, request_id: str, rate: float | None) -> bytes:
    size = len(data)
    mbps = rate or COLD_MBPS
    # At 50 Mbps, 20% of 64 KiB takes about 2 ms to transmit.
    minimum = SLOW_MIN_BYTES if mbps < 50 else FAST_MIN_BYTES
    if not minimum <= size <= MAX_BYTES or size * 8 < mbps * 1000:
        return data

    started = time.monotonic()
    try:
        import zstandard
    except ImportError:
        logger.warning("[%s] Codex upload compression unavailable", request_id)
        return data
    try:
        candidate = await asyncio.to_thread(_candidate, data)
    except zstandard.ZstdError as exc:
        logger.warning(
            "[%s] Codex upload compression failed error=%s", request_id, type(exc).__name__
        )
        return data
    elapsed = (time.monotonic() - started) * 1000
    if candidate is None:
        reason = "sample"
    elif worthwhile(size, len(candidate), mbps, elapsed):
        reason = "zstd"
        data = candidate
    else:
        reason = "low_gain"
    logger.info(
        "[%s] Codex upload encoding=%s json_bytes=%d wire_bytes=%d encode_ms=%.2f rate_mbps=%.2f decision=%s",
        request_id,
        "zstd" if reason == "zstd" else "identity",
        size,
        len(data),
        elapsed,
        mbps,
        reason,
    )
    return data
