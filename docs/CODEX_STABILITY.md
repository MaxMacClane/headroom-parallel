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
