# Codex stability on macOS

This branch tracks a locally modified Headroom proxy. Read this page first when
investigating a reconnect. The active installation may differ from Git. Check
the running process and its profile before interpreting counters.

See [R13](#r13-adaptive-zstandard) for the current experimental upload rule.
The earlier R11 settings below describe the original implementation.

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
real network latency. Upstream support was unverified at R11.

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

## R13 Adaptive Zstandard

The isolated branch starts at `37e6c795`. It changes only the opt-in streaming
HTTP POST to the exact ChatGPT Codex Responses URL on the subscription route.
Keep `HEADROOM_CODEX_HTTP_ZSTD` unset or set it to `0` to disable it. Set it
to `1` only when starting a test process. Restart that process without the flag
to roll back. This flag has different eligibility rules on R11 and R12.

### What Codex sends

The [Codex HTTP client](https://github.com/openai/codex/blob/rust-v0.179.0-alpha.5.1/codex-rs/core/src/client.rs#L2251-L2260)
checks request compression, backend authentication and
[the provider name](https://github.com/openai/codex/blob/rust-v0.179.0-alpha.5.1/codex-rs/model-provider-info/src/lib.rs#L727-L729).
The name must match [OpenAI](https://github.com/openai/codex/blob/rust-v0.179.0-alpha.5.1/codex-rs/model-provider-info/src/lib.rs#L86)
exactly. There is no size test in that decision. Accept-Encoding describes
acceptable replies. Content-Encoding describes the body being sent.

All 672 historical incoming Codex POSTs of at least 20,000,000 bytes examined
had no Content-Encoding, including 271 from 0.179.0-alpha.5.1. A separate
Codex CLI 0.179.0 loopback test used an ephemeral profile, synthetic ChatGPT
auth and the same local base URL. With the provider named
`OpenAI via Headroom proxy`, all three requests were plain, up to 21,167,442
bytes. With the provider named `OpenAI`, all three used Zstandard, including
the smallest 32,861-byte JSON. Repeated synthetic instructions in
`model_instructions_file` allowed testing beyond a single message's size limit.
Leave the installed provider name unchanged. The hop to ChatGPT has its own
encoding decision after semantic compression.

### Selection and diagnostics

1. Serialize the final JSON once. Keep the original decoded bytes if unchanged.
   Skip bodies above 64 MiB. Start at 100 Mbps and a 128 KiB minimum. Below
   50 Mbps lower the minimum to 64 KiB. Skip work if even saving every byte
   could not save 1 ms.
2. At 256 KiB or more, test three 4 KiB slices from the start, middle and end.
   Reject samples saving under 20%. A heterogeneous body can be misclassified.
3. Encode the entire candidate at level 1 off the event loop. Require at least
   20% fewer bytes and at least 1 ms estimated net benefit. Compute milliseconds
   as `8 * saved_bytes / (1000 * Mbps) - elapsed_ms`, including scheduling and
   sampling. A local codec failure falls back to the original bytes. Forward
   HTTP 415 without replaying the POST.
4. Update the in-process estimate only after a 2xx response and a completed
   local body write of at least 256 KiB on the wire. The first sample sets
   the rate. Later samples carry 25% weight. Socket buffering, multiplexing
   and changing VPN conditions limit its accuracy. Local write completion
   does not prove delivery.
5. For candidates correlate `json_bytes`, `wire_bytes`, `encode_ms`,
   `rate_mbps` and `decision` with the request ID, upload phase, headers and
   terminal SSE event. Include bypassed requests when measuring total savings.
   The wire stage does not change the semantic result, token counts, cache
   keys or WebSocket frames.

### Reproduction and observations

Run the following commands in the isolated checkout with its test environment active.

```sh
python -m pytest -o addopts= -q tests/test_codex_wire_zstd.py
python benchmarks/codex_upload.py
PYTHONPATH=. python benchmarks/codex_upload.py --paced
```

The first benchmark measures level 1 on four synthetic payload families,
4 KiB to 4 MiB, one or five concurrent workers. With five simultaneous 64 KiB
bodies, Base64 saved 24.7% at 0.198 ms p95, mixed data saved 62.2% at 0.214 ms,
and random printable data saved only 17.2%. For 32 KiB Base64 the modeled net
benefit at 100 Mbps was 0.46 ms. Sixty historical large local writes had
a median effective rate near 2.1 Mbps.

The paced benchmark adds a transfer delay on loopback. It does not reproduce
TCP congestion or actual provider latency. At 100 Mbps the preliminary 64 KiB
trial sometimes spent more time encoding than it saved. The final rule gave
these median times from three pairs using Base64.

| Simulated rate | JSON | Plain | Adaptive | Selected body |
|---|---:|---:|---:|---:|
| 2.1 Mbps | 64 KiB | 251.00 ms | 192.10 ms | 49,330 B |
| 2.1 Mbps | 128 KiB | 502.25 ms | 378.92 ms | 98,612 B |
| 100 Mbps | 64 KiB | 6.82 ms | 6.80 ms | 65,536 B |
| 100 Mbps | 128 KiB | 12.96 ms | 10.76 ms | 98,612 B |

The R12 five-session fixture was repeated with plain input and alternating
identity and Zstandard replies from a stub. Five real Codex CLI processes per
run received one completion each. The local ONNX model ran with five slots
and five workers. The longest turns were 29.62 s plain and 29.64 s adaptive.
Maximum scheduling lag was 2.714 s and 2.644 s. Both runs drained all streams
and workers. These repetitive contexts are useful for stress testing only.

An isolated proxy also sent synthetic prompts through the real ChatGPT
subscription endpoint. A plain gpt-5.4 control returned 400 and the pair
stopped there. Two pairs with the configured model succeeded. With the final
threshold, the same 149,367-byte JSON size resulted in 149,367 plain bytes
or 11,680 Zstandard bytes. The local write spans were 204.4 ms and 1.5 ms.
Both returned HTTP 200, the expected text and a completed Codex turn.
Responses were identity even when compression was accepted. Fragmented
identity, gzip and Zstandard replies were verified separately with mocks.
No automatic replay was needed. These small paired checks with repetitive
padding prove compatibility only. A live five-session load, typical savings,
cache hit rates and recurrence of long timeouts remain unmeasured.

The selected regression suites passed 504 tests with the local profile and
501 under defaults. Each skipped 14 API-key cases and one pending WebSocket
performance fixture. Deployment and port changes remain separate decisions.

## R13 operational trial on macOS, 2026-12-19

### Русский

На отдельном экземпляре `034d3702` включили адаптивный Zstandard. Сохранили
локальную модель Kompress ONNX, пять слотов, пять исполнителей и прежние
временные бюджеты. Провайдер Codex и MCP настроены на один экземпляр.
Предыдущая сборка `37e6c795` оставлена для возврата. Повторный запуск из
чистого окружения подключился к уже работающему процессу. Перезагрузку Mac
пока не проверяли.

Проверили готовность модели, вызов MCP `headroom_stats` и один синтетический
ход Codex через реальный ChatGPT. Получены HTTP 200, ответ OK и завершение хода.
Измерения приведены ниже. Этот запрос исключается из статистики обычной работы.
Результаты рабочих сессий пока не подведены.

### English

An isolated installation of `034d3702` now runs the adaptive upload experiment.
The local ONNX model, five Kompress slots, five executor workers and time
budgets match the previous profile. Codex and MCP were configured together
after checking a backup and exercising both rollback routes on a temporary
copy. The earlier `37e6c795` process stayed available. A second launch from a
clean environment reused the running instance. A full reboot remains untested.

The readiness check and MCP `headroom_stats` call passed. A single synthetic
Codex CLI turn through the installed proxy and ChatGPT returned HTTP 200,
the expected text and a completed turn. Repeated padding exercised the
transport threshold. Semantic token count was unchanged on this input.

| Installed build check | Result |
|---|---:|
| Final JSON before HTTP encoding | 149,371 B |
| Zstandard body | 11,689 B |
| Encoding including scheduling | 0.34 ms |
| Proxy time to first byte | 1,063 ms |
| Proxy turn duration | 2,459 ms |
| End-to-end CLI duration | 4.17 s |

### Field measurements pending

Exclude the synthetic turn above. For the working sessions, record the
observed concurrency, time window, number of Responses POSTs, number encoded,
total pre-encoding and wire bytes including plain requests, encoding cost,
upload and first-byte latency, cache reads, terminal outcomes and worker
recovery. Report missing samples and retries separately. Keep raw logs,
prompts, session identifiers, authentication and workstation paths private.
