# Codex stability on macOS

This branch tracks a locally modified Headroom proxy. Read this page first when
investigating a reconnect. The active installation may differ from Git. Check
the running process and its profile before interpreting counters.

## Recovery points

- Upstream base: `2a954b69b4355416fe31341d928c3b03588b660f`. The package
  metadata says 0.31.0. The source build reported 0.32.0-dev.
- Local baseline
  (`f6362b35`) includes all 38 local code and test files through R9. Rebuilding
  them from five archived files and six patch sets gave byte-identical results.
  This snapshot predates the stream fixes and contains known defects.
- Never reset the running checkout to reproduce an issue. Check out the desired
  commit in a separate directory. Keep the local Rust extension, dependency
  environment, credentials, logs, model files and cache databases out of Git.
  Build native dependencies for the matching checkout as described in
  [RUST_DEV.md](../RUST_DEV.md). Use a dedicated test home and a mock upstream.

## Local launch profile

The operator confirmed five Kompress slots and five executor workers. The
following values matched the running process at audit time. They are explicit
launch settings. The stock defaults differ.

```sh
export HEADROOM_KOMPRESS_MAX_CONCURRENT=5
export HEADROOM_COMPRESSION_MAX_WORKERS=5
export HEADROOM_COMPRESSION_DEADLINE_MS=3500
export HEADROOM_CODEX_WS_COMPRESSION_TIMEOUT_SECONDS=20
export HEADROOM_VPN_INTERFACE=auto
```

The observed savings profile was `coding`, with optimization and cache enabled.
VPN auto-selection requires one eligible AmneziaWG session. Keep the binding
when retrying or falling back to HTTP. Never silently switch to direct egress.
Codex can use its normal provider while the isolated proxy is under test.

| Clock | Baseline | Scope |
|---|---:|---|
| Kompress block | 3.5 s | Individual block, bounded by remaining request budget |
| Codex WebSocket compression | 20 s | Stop admitting new work after 13 s |
| Codex HTTP compression | 30 s | Stop admitting new work after 19.5 s |
| First client WS frame | 60 s | Client startup after the handshake |
| Responses HTTP headers | 300 s | Shared deadline across eligible attempts after compression |
| HTTP read | 300 s | Separate transport read timeout |

The 65% work budget leaves time for already running work and serialization.
The executor admits up to 10 tasks. A native call can outlive its waiter.
`leaked_threads_total` increments when a late worker finishes. Inspect running
and pending counts to diagnose actual saturation. A previous synthetic replay
with five parallel 17,170,954-byte requests saved 3.47–5.23% at 10 seconds
and 8.85–9.37% at 20 seconds. Preserve tool IDs, unprocessed content and order.
Remeasure on identical data before changing these limits.

## Local change history

| Stage | Behavior to preserve | Tests or implementation |
|---|---|---|
| Earlier changes | 500 MiB request cap, separate 10 MiB SSE parsing buffer, review-model pricing guard | proxy/helpers.py, test_codex_auto_review_pricing.py |
| R1 | Bind macOS sockets before connect. Detect a new tunnel session even on the same interface and retire the old pool | test_amnezia_session.py, test_headroom_vpn_reconnect.py, test_vpn_transport_stage.py |
| R2 | Private rotating logs with safe error classes and request correlation | test_private_proxy_log.py |
| R3 | Bound executor admission and native slots. Release capacity when work actually ends | test_proxy_compression_executor.py |
| R4 | Track model readiness and preserve original input on failure. Stop scheduling at the shared deadline | test_r4_kompress_readiness.py, test_codex_ws_compression_budget.py |
| R5 | Bound handshake retries and fallback. Avoid replay after ambiguous HTTP failures or partial output | test_r5_responses_transport.py |
| R6 | Coalesce model metadata loads and scope cached data to account and client | test_r6_codex_registry_cache.py |
| R7 | Preserve stream bytes and distinguish actual, estimated and unknown output usage | test_r7_openai_stream_usage.py |
| R8 | Sanitize relay exceptions, close failed sessions and recover on the next request | test_r8_proxy_recovery.py |
| R9 | Check local LiteLLM pricing before lookup. Preserve unknown prices and explicit zero rates | test_codex_auto_review_pricing.py, test_proxy_streaming_resilience.py |

## Investigating a disconnect

Follow [Responses routing](../headroom/proxy/handlers/openai.py),
[HTTP streaming](../headroom/proxy/handlers/streaming.py),
[transport retry rules](../headroom/proxy/transport_retry.py) and
[outcome accounting](../headroom/proxy/outcome.py). ChatGPT OAuth bypasses
buffered CCR retrieval. Keep provider cache reads, compression-unit reuse,
registry cache hits and local response-cache hits separate.

1. Record the build, transport, profile and process start. Separate queue time,
   compression, outbound dispatch, headers, first event, terminal event and EOF.
2. Correlate proxy events internally by request ID. Share only aggregate timings,
   event types and error classes. Keep wire debugging off for real traffic.
3. Classify pre-header failure separately from an interrupted body. The old
   `phase=read` label occurred in both paths. The audit found 67 header timeouts
   around 300 seconds. Four client EOF records followed three header timeouts
   and one VPN binding error by 13–15 ms. Timing alone cannot identify why
   upstream headers were delayed or prove that a terminal event was lost.
4. Reproduce with synthetic input first. The baseline returned HTTP 200 and
   an error with no code before headers, counted early SSE EOF as success,
   could retain resources before the first iterator step, could attribute an
   interrupted second WS turn to a completed first turn, and dropped fallback
   events with no space after the data field separator.
5. Require one upstream POST on ambiguous failure, no invented completion,
   correct failure accounting, cleanup and a successful following request.
   Exercise concurrent sessions, cold and warm cache, large contexts and
   overload separately. Record what was simulated and what ran live.

No production deployment is implied by a commit or a passing test suite.

## R10. Responses stream boundaries

Of the first 20 synthetic boundary checks, 18 failed against the R9 baseline.
The fixes are in `53bfa863` and `fa821243`. They do not change the five launch
settings or the header deadline.

- A transport timeout before headers returns HTTP 504. Other connection failures
  and failed VPN binding return 502. Both carry a JSON error code. A real upstream
  HTTP error keeps its status. Never replay a POST after an ambiguous failure.
- Once SSE begins, a missing terminal event or an interrupted read produces
  `response.failed`. A generic error with a code still produced an unexplained
  EOF in the Codex CLI probe. An unfinished event stays buffered so the separator
  for a local error cannot accidentally dispatch a truncated completion.
- A terminal event releases the HTTP transport even when the peer keeps the
  body open. Only `response.completed` drains pending messages as a success.
  Failure accounting excludes interrupted upstream responses from savings.
  ASGI disconnects during response startup also release the upstream stream.
- WebSocket state tracks the current turn. A clean close with a pending turn
  produces a failure and close code 1011. A previous completion cannot hide
  the next interruption. The memory path records completion only on the matching
  event. HTTP fallback assembles complete SSE messages across chunk boundaries.

Run these checks from the checkout in a dedicated test environment with the
matching native extension. No provider credentials are needed.

```sh
python -m pytest -o addopts= -q tests/test_responses_stream_boundaries.py \
  tests/test_r5_responses_transport.py tests/test_r7_openai_stream_usage.py \
  tests/test_r8_proxy_recovery.py tests/test_codex_wire_zstd.py
```

## R11. Isolated transport experiment

All 67 historical pre-header timeouts involved outgoing JSON bodies between
20,122,353 and 45,752,590 bytes. The 300-second deadline includes sending
the body. The old logs cannot separate slow upload from slow response headers.
With HTTP transport tracing available, `phase=upload` means the client was still
writing. `phase=await_headers` follows completion of the local write. This does
not guarantee server receipt. Correlate the upload timing, byte count and
failure by request ID. Keep request bodies and credentials out of incident notes.

Commit `cde7952d` adds an experiment disabled by default. Set
`HEADROOM_CODEX_HTTP_ZSTD=1` only in the test process. It applies to streaming
ChatGPT subscription Responses POSTs originally encoded with Zstandard and
between 1 and 64 MiB after serialization. The proxy encodes the final JSON once
at level 1 off the event loop. It sends plain bytes if encoding fails locally
or cannot reduce the size. A rejection such as 415 is forwarded without a
second POST. Unset the flag to restore normal transport. This experiment leaves
semantic compression, cache keys, other providers and WebSocket frames alone.

Five concurrent loopback POSTs with varying ratios of repeated code and random
Base64 text used 144,994,113 bytes plain and 66,227,679 bytes encoded. All
decoded bodies matched. Encoding took 32–121 ms including scheduling. Total
loopback time was 228 ms plain and 227 ms encoded. The 54.3% byte reduction
is specific to this synthetic mix. It is not a token saving or a prediction of
real network latency. Upstream support remains unverified.

## Isolated verification on 2026-12-19

- In the selected regression suite, 488 tests passed under the local settings
  and 485 under defaults. The difference is three local profile checks. Both
  runs skipped 14 live API tests and one disabled WebSocket performance test.
- Five concurrent Codex CLI 0.179.0 processes used temporary homes and loopback
  responses from the patched ASGI handler. With client retries disabled, a
  completion succeeded and four injected failures surfaced the actual reason,
  one POST each. Client retry policy can still produce reconnects.
- Offline ONNX and the normal compression executor completed five simultaneous
  17,170,954-byte fixtures in 13.10–13.39 seconds with zero workers left busy.
  Offline token counts fell 6.87% in this run versus 7.34% before changes.
  Three 1,161,992-byte fixtures saved 39.06% versus 38.85%. Results vary under
  the time budget. In a separate cache run the second pass hit 45 of 48 units
  and finished the remaining work. The third hit all 48 and reproduced the
  second pass in 14–18 ms. These are local unit hits, not provider cache hits.

## R12. Keep telemetry off the event loop

The HTTP path computes waste statistics after semantic compression. With five
simultaneous requests, synchronous parsing of tool outputs took 1.47–1.69 s
per request on the event loop. For decoded inputs of at least 1 MiB this work
now uses the existing bounded compression pool and only the remaining HTTP
compression budget. If admission or timing fails, skip those statistics, log
the phase and error class, and continue sending the compressed request.
Cancellation does not free a running native worker before it exits.

Five temporary Codex CLI sessions sent requests through a loopback fixture to
one Headroom ASGI application. The fixture appended each real CLI input to
a separate synthetic context of 22,119,170 bytes and supplied a synthetic
subscription route with Zstandard enabled. A stub at the outgoing HTTP boundary
decoded each body and checked user markers and ordered call and result IDs.
No real model or ChatGPT account participated. Each client received exactly one
successful turn with retries disabled. Active streams and busy workers returned
to zero. A separate test drained 50 simulated WebSocket sessions.

| Paired local runs | Before R12 | After R12 |
|---|---:|---:|
| Maximum scheduling delay above a 50 ms heartbeat | 6.24 s | 2.61 s |
| Awaiting the compression executor | 19.56–26.30 s | 19.64–20.54 s |
| Total CLI time | 30.15–30.19 s | 29.89–29.92 s |

This is a small controlled comparison. Parsing still costs CPU and the overall
time remains close to 30 seconds. The end-to-end test does not establish
sustained throughput or explain the historical 300-second waits. Before
deployment, compare the same controlled inputs on an isolated real upstream
route with the flag off first. Check upload duration, time to headers, first
event, terminal event, retry count and worker recovery. Stop on rejection or
unexpected replay. Keep the running installation and its settings unchanged
until that check is separately approved.
