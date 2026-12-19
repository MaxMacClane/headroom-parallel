"""Synthetic Zstandard measurements. Optional paced mode uses only loopback."""

import argparse
import asyncio
import base64
import json
import random
import statistics
import time

import zstandard


def fixture(size, kind, seed):
    rng = random.Random(seed)
    header = b'{"model":"test","stream":true,"input":"'
    n = size - len(header) - 2
    if kind == "code":
        body = b"".join(
            f"def check_{i}(node): return node.status == {rng.randrange(1000)} and node.ready; ".encode()
            for i in range(n // 40 + 1)
        )
    elif kind == "mixed":
        body = b"".join(
            b"result: " + base64.b64encode(rng.randbytes(24)) + b" completed successfully; "
            for _ in range(n // 55 + 1)
        )
    elif kind == "base64":
        body = base64.b64encode(rng.randbytes(n))
    else:
        alphabet = bytes(i for i in range(32, 127) if i not in (34, 92))
        body = bytes(rng.choices(alphabet, k=n))
    value = header + body[:n] + b'"}'
    assert len(value) == size
    json.loads(value)
    return value


async def measure(data):
    start = time.perf_counter()
    encoded = await asyncio.to_thread(lambda: zstandard.ZstdCompressor(level=1).compress(data))
    ms = (time.perf_counter() - start) * 1000
    return len(encoded), ms


async def main():
    await asyncio.gather(*(measure(b"warm" * 8000) for _ in range(5)))
    print("kind,kib,parallel,ratio,p50_ms,p95_ms,net_2mbps_ms,net_100mbps_ms,net_1000mbps_ms")
    for kib in (4, 8, 16, 32, 64, 128, 256, 1024, 4096):
        for kind in ("code", "mixed", "base64", "printable"):
            size = kib * 1024
            bodies = [fixture(size, kind, i) for i in range(5)]
            for count in (1, 5):
                times, lengths = [], []
                for _ in range(10):
                    for length, ms in await asyncio.gather(*(measure(b) for b in bodies[:count])):
                        times.append(ms)
                        lengths.append(length)
                p95 = statistics.quantiles(times, n=20, method="inclusive")[18]
                wire = statistics.median(lengths)
                fields = [
                    kind,
                    kib,
                    count,
                    round(wire / size, 4),
                    round(statistics.median(times), 3),
                    round(p95, 3),
                ]
                fields.extend(
                    round((size - wire) * 8 / (rate * 1000) - p95, 3) for rate in (2, 100, 1000)
                )
                print(*fields, sep=",", flush=True)


async def serve(reader, writer):
    try:
        while line := await reader.readline():
            size, compressed, rate = map(int, line.split())
            if not (0 < size <= 131072 and compressed in (0, 1) and rate in (2100, 100000)):
                return
            data = await reader.readexactly(size)
            await asyncio.sleep(size * 8 / (rate * 1000))
            if compressed:
                data = zstandard.ZstdDecompressor().decompress(data, max_output_size=131072)
            writer.write(str(len(data)).encode() + b"\n")
            await writer.drain()
    finally:
        writer.close()


async def simulate():
    """Add a per-body delay to approximate a link. This is not a WAN benchmark."""
    from headroom.proxy.codex_upload import encode_upload

    print("kbps kib selected_lengths median_plain_ms median_adaptive_ms")
    async with await asyncio.start_server(serve, "127.0.0.1", 0) as server:
        r, w = await asyncio.open_connection(*server.sockets[0].getsockname())
        for rate in (2100, 100000):
            for size in (32, 64, 128):
                raw = fixture(size * 1024, "base64", 18)
                costs = [[], []]
                counts = []
                for i in range(3):
                    for on in (i % 2, 1 - i % 2):
                        t = time.perf_counter()
                        wire = await encode_upload(raw, "test", rate / 1000) if on else raw
                        if on:
                            counts.append(len(wire))
                        w.write(f"{len(wire)} {int(wire is not raw)} {rate}\n".encode() + wire)
                        await w.drain()
                        length = int(await r.readline())
                        assert length == len(raw)
                        costs[on].append((time.perf_counter() - t) * 1000)
                print(
                    rate, size, counts, *[round(statistics.median(c), 2) for c in costs], flush=True
                )
        w.close()
        await w.wait_closed()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--paced", action="store_true", help="simulate transfer delay over loopback"
    )
    args = parser.parse_args()
    asyncio.run(simulate() if args.paced else main())
