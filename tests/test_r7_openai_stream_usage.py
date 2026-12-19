import asyncio
import json
from unittest.mock import AsyncMock

import httpx
import pytest

from tests.test_proxy_streaming_request_logger import _build_proxy_with_real_logger
from tests.test_r5_responses_transport import open_responses_stream


def event(data, *, newline="\r\n"):
    return ("data: " + json.dumps(data, ensure_ascii=False) + newline * 2).encode()


@pytest.mark.parametrize(
    ("data", "source", "tokens", "billable"),
    [
        (
            event({"type": "response.created", "response": {"usage": {"input_tokens": 4}}})
            + event({"type": "response.completed", "response": {"usage": {"output_tokens": 23}}}),
            "actual",
            23,
            23,
        ),
        (
            event({"choices": [], "usage": {"prompt_tokens": 4, "completion_tokens": 0}}),
            "actual",
            0,
            0,
        ),
        (
            event({"type": "response.output_text.delta", "delta": "Привет"})
            + event({"type": "response.completed", "response": {"usage": {"output_tokens": None}}}),
            "estimated",
            3,
            0,
        ),
        (
            event({"choices": [{"delta": {"content": "abcd"}}]}) + b"data: [DONE]\n\n",
            "estimated",
            1,
            0,
        ),
        (
            event({"type": "response.output_text.delta", "delta": "partial"})
            + event(
                {"type": "response.incomplete", "response": {"usage": {"output_tokens": True}}}
            ),
            "unknown",
            None,
            0,
        ),
        (
            event({"type": "response.output_text.delta", "delta": "partial"})
            + b'data: {"type":"response.completed","response":',
            "unknown",
            None,
            0,
        ),
        (
            event({"type": "response.output_text.delta", "delta": "tool follows"})
            + event({"type": "response.function_call_arguments.delta", "delta": "{}"})
            + event({"type": "response.completed"}),
            "unknown",
            None,
            0,
        ),
        (event({"type": "response.completed"}), "unknown", None, 0),
        (
            event({"type": "response.incomplete", "response": {"usage": {"output_tokens": 7}}}),
            "actual",
            7,
            7,
        ),
    ],
)
def test_openai_sse_records_provenance_and_preserves_bytes(data, source, tokens, billable):
    class FragmentedStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            for i in range(0, len(data), 3):
                yield data[i : i + 3]

    async def exercise():
        proxy = _build_proxy_with_real_logger(log_full_messages=False)
        proxy.config.request_timeout_seconds = 2
        proxy.config.retry_enabled = False
        upstream = httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            stream=FragmentedStream(),
            request=httpx.Request("POST", "https://test.invalid/v1/responses"),
        )
        proxy.http_client.send = AsyncMock(return_value=upstream)
        path = "/v1/chat/completions" if b'"choices"' in data else "/v1/responses"
        response = await open_responses_stream(proxy, path)
        wire = b"".join([chunk async for chunk in response.body_iterator])
        if data.endswith(b'"response":'):
            assert wire.startswith(data.rsplit(b"data:", 1)[0] + b"event: response.failed")
            assert b"response.completed" not in wire
            proxy.metrics.record_failed.assert_awaited_once()
            proxy.cost_tracker.record_tokens.assert_not_called()
            return
        assert wire == data
        (entry,) = proxy.logger.get_recent(10)
        assert entry["output_tokens"] == tokens
        assert entry["output_tokens_source"] == source
        assert proxy.cost_tracker.record_tokens.call_args.kwargs["output_tokens"] == billable

    asyncio.run(exercise())


def test_client_cancellation_keeps_output_usage_unknown():
    data = event({"type": "response.output_text.delta", "delta": "partial"})

    class PendingStream(httpx.AsyncByteStream):
        closed = False

        async def __aiter__(self):
            yield data
            await asyncio.Event().wait()

        async def aclose(self):
            self.closed = True

    async def exercise():
        proxy = _build_proxy_with_real_logger(log_full_messages=False)
        proxy.config.request_timeout_seconds = 2
        proxy.config.retry_enabled = False
        upstream = PendingStream()
        proxy.http_client.send = AsyncMock(
            return_value=httpx.Response(
                200,
                headers={"content-type": "text/event-stream"},
                stream=upstream,
                request=httpx.Request("POST", "https://test.invalid/v1/responses"),
            )
        )
        response = await open_responses_stream(proxy)
        assert await anext(response.body_iterator) == data
        await response.body_iterator.aclose()
        assert upstream.closed
        (entry,) = proxy.logger.get_recent(10)
        assert entry["output_tokens"] is None
        assert entry["output_tokens_source"] == "unknown"
        assert proxy.http_client.send.await_count == 1

    asyncio.run(exercise())
