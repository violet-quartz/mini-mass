from itertools import cycle
import asyncio
import json
import unittest
from unittest.mock import Mock, patch

import httpx
from starlette.datastructures import State

from gateway.auth import AuthResult
from gateway.gateway import app, limiter
from gateway.rate_limiting import TenantRateLimiter
from gateway.stream_timeout import StreamTimeout, StreamTimeoutError, TimeoutConfig

TOKEN = b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n'
ROLE = b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n'
DONE = b'data: [DONE]\n\n'


class StreamTimeoutTests(unittest.IsolatedAsyncioTestCase):
    async def test_deadlines_and_downstream_pause(self):
        now = 0
        timer = StreamTimeout(ttft=10, inter_token=3, clock=lambda: now)
        now += 9
        with timer.reading():
            pass
        self.assertEqual(timer.deadline, 10)
        timer.on_output()
        with timer.forwarding():
            now += 100
        self.assertEqual(timer.deadline, 112)
        now += 2
        timer.on_output()
        now += 3
        with self.assertRaises(StreamTimeoutError) as exc:
            with timer.reading():
                self.fail("expired deadline")
        self.assertEqual(exc.exception.code, "inter_token_timeout")


class StalledStream(httpx.AsyncByteStream):
    def __init__(self, *chunks):
        self.chunks = chunks
        self.closed = False

    async def __aiter__(self):
        for chunk in self.chunks:
            yield chunk
        await asyncio.sleep(10)

    async def aclose(self):
        self.closed = True


class GatewayTimeoutTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.insert = self.enterContext(patch("gateway.storage.insert_record"))
        state = State()
        state.auth = Mock()
        state.auth.authenticate.return_value = AuthResult(tenantId="tenant")
        state.tokenizer = Mock()
        state.tokenizer.apply_chat_template.return_value = [1, 2]
        state.rate_limiter = TenantRateLimiter({"tenant": {"rpm": 30, "tpm": 500}})
        self.stream = StalledStream()
        async def upstream(request):
            if self.stream is None:
                await asyncio.sleep(10)
            return httpx.Response(200, stream=self.stream)
        upstream_client = await self.enterAsyncContext(httpx.AsyncClient(
            transport=httpx.MockTransport(upstream)
        ))
        state.http_clients = cycle([upstream_client])
        self.enterContext(patch.object(app, "state", state))
        self.client = await self.enterAsyncContext(httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://gateway"
        ))

    async def check_timeout(self, config, code):
        before = limiter.borrowed_tokens
        with patch("gateway.gateway.TIMEOUTS", config):
            response = await asyncio.wait_for(self.client.post(
                "/v1/chat/completions", json={"messages": [{"role": "user", "content": "hi"}],
                                             "max_tokens": 8, "stream": True}
            ), 2)
        self.insert.assert_called_once()
        record = self.insert.call_args.args[0]
        self.assertEqual(record.request_status, code)
        self.assertEqual(record.error_code, code)
        self.assertEqual(record.http_status, response.status_code)
        self.assertEqual(response.headers["x-request-id"], record.request_id)
        self.assertEqual(limiter.borrowed_tokens, before)
        if self.stream is None:
            self.assertEqual(response.status_code, 504)
            self.assertEqual(response.json()["error"]["code"], code)
            self.assertEqual(record.settlement_status, "refund")
        else:
            self.assertTrue(self.stream.closed)
            self.assertEqual(response.status_code, 200)
            self.assertNotIn("[DONE]", response.text)
            events = [json.loads(line[5:]) for line in response.text.splitlines() if line.startswith("data:")]
            self.assertEqual(events[-1]["error"]["code"], code)
            self.assertEqual(record.settlement_status, "reserved")
        return record

    async def test_timeout_waiting_for_headers(self):
        self.stream = None
        await self.check_timeout(TimeoutConfig(0.05, 1, 1), "ttft_timeout")

    async def test_total_before_headers(self):
        self.stream = None
        await self.check_timeout(TimeoutConfig(1, 1, 0.05), "total_timeout")

    async def test_ttft_ignores_role_heartbeat_and_fragment(self):
        self.stream = StalledStream(ROLE, b": heartbeat\r\n\r\n", TOKEN[:10])
        record = await self.check_timeout(TimeoutConfig(0.05, 1, 1), "ttft_timeout")
        self.assertIsNone(record.first_output_time)

    async def test_inter_token_timeout_after_partial_usage(self):
        self.stream = StalledStream(TOKEN, b'data: {"usage":{"completion_tokens":1}}\n\n')
        record = await self.check_timeout(TimeoutConfig(1, 0.05, 1), "inter_token_timeout")
        self.assertEqual(record.usage_status, "PARTIAL")
        self.assertIsNotNone(record.first_output_time)

    async def test_total_mid_stream(self):
        self.stream = StalledStream(TOKEN)
        await self.check_timeout(TimeoutConfig(1, 1, 0.05), "total_timeout")

    async def run_with_slow_send(self, config, delay):
        scope = {
            "type": "http", "asgi": {"spec_version": "2.4"}, "method": "POST",
            "path": "/v1/chat/completions", "query_string": b"", "headers": [],
        }
        sent = []

        async def receive():
            return {"type": "http.request", "body": b'{"messages":[{"role":"user","content":"hi"}],"max_tokens":8}'}

        async def send(message):
            if message.get("body") == TOKEN:
                await asyncio.sleep(delay)
            sent.append(message)

        with patch("gateway.gateway.TIMEOUTS", config):
            await asyncio.wait_for(app(scope, receive, send), 2)
        self.assertFalse(sent[-1]["more_body"])
        self.assertTrue(self.stream.closed)
        return b"".join(message.get("body", b"") for message in sent)

    async def test_slow_send_does_not_spend_inter_token_budget(self):
        class NormalStream(StalledStream):
            async def __aiter__(self):
                yield TOKEN
                yield DONE

        self.stream = NormalStream()
        body = await self.run_with_slow_send(TimeoutConfig(1, 0.03, 1), 0.08)
        self.assertEqual(body, TOKEN + DONE)
        self.assertEqual(self.insert.call_args.args[0].request_status, "success")

    async def test_total_includes_slow_send(self):
        self.stream = StalledStream(TOKEN)
        body = await self.run_with_slow_send(TimeoutConfig(1, 1, 0.08), 5)
        self.assertIn(b"total_timeout", body)
        self.assertNotIn(DONE, body)
        self.assertEqual(self.insert.call_args.args[0].request_status, "total_timeout")

    async def test_engine_error_survives_later_timeouts(self):
        error = b'data: {"error":{"code":"model_failed"}}\n\n'
        for config in (TimeoutConfig(1, 1, 0.05), TimeoutConfig(0.05, 1, 1)):
            with self.subTest(config=config):
                self.stream = StalledStream(error)
                body = await self.run_with_slow_send(config, 0)
                record = self.insert.call_args.args[0]
                self.assertEqual(record.request_status, "engine_error")
                self.assertEqual(record.error_code, "model_failed")
                self.assertEqual(body, error)
                self.assertEqual(record.http_status, 200)

    async def test_oversized_event_closes_upstream_and_sends_error(self):
        self.stream = StalledStream(TOKEN + b"data: " + b"x" * 10000)
        with patch("gateway.gateway.MAX_SSE_EVENT_BYTES", 64):
            body = await self.run_with_slow_send(TimeoutConfig(1, 1, 5), 0)
        self.assertTrue(body.startswith(TOKEN))
        self.assertEqual(json.loads(body[len(TOKEN) + 5:])["error"]["code"], "sse_event_too_large")
        self.assertNotIn(DONE, body)
        record = self.insert.call_args.args[0]
        self.assertEqual(record.request_status, "upstream_error")
        self.assertEqual(record.error_code, "sse_event_too_large")
        self.assertEqual(record.settlement_status, "reserved")

    async def test_stalled_drain_preserves_final_usage_and_releases_slot(self):
        final = b'data: {"choices":[],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}}\n\n'
        self.stream = StalledStream(TOKEN + final + DONE)
        before = limiter.borrowed_tokens
        with patch("gateway.gateway.drain_timeouts") as counter:
            body = await self.run_with_slow_send(TimeoutConfig(1, 1, 5, drain=0.04), 0)
            counter.inc.assert_called_once()
        self.assertEqual(body, TOKEN + final + DONE)
        self.assertEqual(limiter.borrowed_tokens, before)
        record = self.insert.call_args.args[0]
        self.assertEqual((record.request_status, record.error_code), ("success", None))
        self.assertEqual((record.usage_status, record.settlement_tokens), ("FINAL", -7))

    async def test_total_deadline_during_drain_preserves_success(self):
        self.stream = StalledStream(TOKEN + DONE)
        body = await self.run_with_slow_send(TimeoutConfig(1, 1, 0.08, drain=5), 0)
        self.assertEqual(body, TOKEN + DONE)
        self.assertEqual(self.insert.call_args.args[0].request_status, "success")

    async def test_drain_counts_bytes_from_same_and_following_chunks(self):
        class ExcessData(StalledStream):
            async def __aiter__(self):
                yield DONE + b"123"
                yield b"456"
                raise AssertionError("read past the drain budget")

        self.stream = ExcessData()
        with patch("gateway.gateway.MAX_DRAIN_BYTES", 6):
            body = await self.run_with_slow_send(TimeoutConfig(1, 1, 5), 0)
        self.assertEqual(body, DONE)
        self.assertEqual(self.insert.call_args.args[0].request_status, "success")

    async def test_drain_failure_does_not_replace_engine_error(self):
        error = b'data: {"error":{"code":"model_failed"}}\n\n'

        class BrokenDrain(StalledStream):
            async def __aiter__(self):
                yield error + DONE
                raise httpx.RemoteProtocolError("broken after DONE")

        self.stream = BrokenDrain()
        body = await self.run_with_slow_send(TimeoutConfig(1, 1, 5), 0)
        self.assertEqual(body, error + DONE)
        record = self.insert.call_args.args[0]
        self.assertEqual((record.request_status, record.error_code), ("engine_error", "model_failed"))
