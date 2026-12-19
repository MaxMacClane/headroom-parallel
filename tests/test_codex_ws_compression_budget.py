import pytest

from headroom.proxy.handlers import openai


@pytest.mark.parametrize(
    ("configured", "global_cap", "expected"),
    [
        (None, 30, 5),
        ("10", 30, 10),
        ("10", 8, 8),
        ("broken", 30, 5),
        ("0", 30, 5),
        ("-1", 30, 5),
        ("nan", 30, 5),
        ("inf", 30, 5),
    ],
)
def test_codex_websocket_compression_budget(monkeypatch, configured, global_cap, expected):
    if configured is None:
        monkeypatch.delenv("HEADROOM_CODEX_WS_COMPRESSION_TIMEOUT_SECONDS", raising=False)
    else:
        monkeypatch.setenv("HEADROOM_CODEX_WS_COMPRESSION_TIMEOUT_SECONDS", configured)
    monkeypatch.setattr(openai, "COMPRESSION_TIMEOUT_SECONDS", global_cap)
    assert openai._codex_ws_compression_timeout_seconds() == expected


@pytest.mark.parametrize("unit_parallelism", [1, 2])
def test_response_budget_preserves_unprocessed_outputs(monkeypatch, unit_parallelism):
    from threading import Lock
    from types import MethodType

    from headroom.transforms.content_router import (
        CompressionStrategy,
        ContentRouter,
        RouterCompressionResult,
    )
    from tests.test_openai_responses_t3_replay_regression import (
        T3_FAILED_CASES,
        _handler_with_router,
        _payload_for_case,
    )

    monkeypatch.setenv("HEADROOM_TOOL_OUTPUT_COMPRESSION_PARALLELISM", str(unit_parallelism))
    router = ContentRouter()
    handler = _handler_with_router(router)
    payload = _payload_for_case(T3_FAILED_CASES[0])
    lock = Lock()
    started = set()

    def remaining():
        with lock:
            return 0.0 if started else 1.0

    def compress(self, content, **kwargs):
        with lock:
            started.add(content)
        return RouterCompressionResult(
            compressed="compressed unit",
            original=content,
            strategy_used=CompressionStrategy.KOMPRESS,
        )

    monkeypatch.setattr(openai, "compression_time_remaining", remaining)
    router.compress = MethodType(compress, router)

    updated, modified, _, _, categories, *_ = (
        handler._compress_openai_responses_live_text_units_with_router(
            payload, model="gpt-5.4-mini", request_id="synthetic-budget"
        )
    )

    assert modified
    assert 1 <= len(started) <= unit_parallelism
    assert categories["request_budget"] == T3_FAILED_CASES[0].unit_count - len(started)
    for original, result in zip(payload["input"], updated["input"], strict=True):
        if original.get("output") in started:
            assert result["output"] == "compressed unit"
        else:
            assert result == original
