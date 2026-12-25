import asyncio
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from dataclasses import fields, replace
from unittest.mock import Mock, patch

import httpx
from starlette.datastructures import State
from starlette.requests import ClientDisconnect

from gateway import storage
from gateway.auth import AuthError, AuthResult
from gateway.gateway import app
from gateway.rate_limiting import TenantRateLimiter
from gateway.request_record import RequestRecord


class StorageSchemaTests(unittest.TestCase):
    def test_init_db_is_repeatable_and_columns_match_record(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "gateway.db"
            storage.init_db(path)
            storage.init_db(path)
            with closing(sqlite3.connect(path)) as conn:
                columns = {row[1] for row in conn.execute("PRAGMA table_info(request_records)")}
            self.assertEqual(columns, {"id"} | {f.name for f in fields(RequestRecord)})


class RequestRecordTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.records = []
        self.enterContext(patch.object(
            storage, "insert_record", lambda r: self.records.append(replace(r)), create=True
        ))
        state = State()
        state.auth = Mock()
        state.auth.authenticate.return_value = AuthResult(tenantId="tenant")
        state.tokenizer = Mock()
        state.tokenizer.apply_chat_template.return_value = [1, 2]
        state.rate_limiter = TenantRateLimiter({"tenant": {"rpm": 10, "tpm": 100}})
        self.handler = Mock()
        state.http_client = await self.enterAsyncContext(httpx.AsyncClient(
            transport=httpx.MockTransport(self.handler)
        ))
        self.enterContext(patch.object(app, "state", state))
        self.client = await self.enterAsyncContext(httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://gateway",
        ))

    async def send(self, model="test", max_tokens=8, headers=None):
        return await self.client.post("/v1/chat/completions", headers=headers, json={
            "model": model, "messages": [{"role": "user", "content": "hi"}],
            "max_tokens": max_tokens, "stream": True,
        })

    async def test_final_usage_and_generated_id(self):
        self.handler.return_value = httpx.Response(200, content=(
            b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n'
            b'data: {"choices":[{"delta":{"content":"hello"}}]}\n\n'
            b'data: {"choices":[],"usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5}}\n\n'
            b'data: [DONE]\n\n'
        ))
        response = await self.send()
        record, = self.records
        self.assertEqual(record.request_id, response.headers["X-Request-ID"])
        self.assertEqual(record.request_id, self.handler.call_args.args[0].headers["X-Request-ID"])
        self.assertEqual((record.tenant_id, record.model), ("tenant", "test"))
        self.assertEqual((record.http_status, record.request_status), (200, "success"))
        self.assertEqual((record.usage_status, record.prompt_tokens, record.completion_tokens), ("FINAL", 2, 3))
        self.assertEqual((record.reserved_tokens, record.settlement_tokens), (10, -5))
        self.assertEqual(record.settlement_status, "refund")
        self.assertLessEqual(record.start_at, record.first_output_time)
        self.assertLessEqual(record.first_output_time, record.ended_at)

    async def test_unauthorized(self):
        app.state.auth.authenticate.return_value = AuthError("missing_api_key", "Missing key")
        await self.send(headers={"X-Request-ID": "original"})
        record, = self.records
        self.assertEqual(record.request_id, "original")
        self.assertEqual((record.http_status, record.request_status), (401, "auth_failed"))
        self.assertEqual(record.error_code, "missing_api_key")
        self.assertIsNone(record.tenant_id)
        self.assertIsNone(record.reserved_tokens)
        self.assertIsNone(record.settlement_status)
        self.assertIsNone(record.prompt_tokens)
        self.assertIsNone(record.completion_tokens)

    async def test_rejection_without_reservation(self):
        await self.send(max_tokens=100)
        record, = self.records
        self.assertEqual((record.http_status, record.request_status), (400, "rate_limited"))
        self.assertEqual(record.error_code, "request_too_large")
        self.assertIsNone(record.reserved_tokens)
        self.handler.assert_not_called()

    async def test_upstream_failure_refunds_all(self):
        self.handler.side_effect = httpx.ConnectError("offline")
        await self.send()
        record, = self.records
        self.assertEqual((record.http_status, record.error_code), (502, "upstream_connect_error"))
        self.assertEqual((record.reserved_tokens, record.settlement_tokens), (10, -10))

    async def test_sse_error_after_partial_usage(self):
        self.handler.return_value = httpx.Response(200, content=(
            b'data: {"choices":[{"delta":{"role":"assistant"}}],"usage":{"completion_tokens":0}}\n\n'
            b'data: {"error":{"code":"engine_error"}}\n\ndata: [DONE]\n\n'
        ))
        await self.send()
        record, = self.records
        self.assertEqual((record.http_status, record.request_status), (200, "engine_error"))
        self.assertEqual(record.error_code, "engine_error")
        self.assertEqual(record.usage_status, "PARTIAL")
        self.assertIsNone(record.first_output_time)
        self.assertIsNone(record.prompt_tokens)
        self.assertEqual(record.completion_tokens, 0)
        self.assertEqual(record.settlement_status, "reserved")

    async def test_concurrent_requests_keep_separate_records(self):
        self.handler.side_effect = lambda req: httpx.Response(
            200, content=b'data: {"choices":[],"usage":{"total_tokens":12}}\n\n'
        )
        await asyncio.gather(*(self.send(name, headers={"X-Request-ID": name}) for name in ("a", "b")))
        self.assertCountEqual([(r.request_id, r.model) for r in self.records], [("a", "a"), ("b", "b")])
        for record in self.records:
            self.assertEqual((record.settlement_status, record.settlement_tokens), ("reduction", 2))

    async def test_broken_upstream_preserves_started_status(self):
        class BrokenStream(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b'data: {"choices":[{"delta":{"content":"first"}}]}\n\n'
                raise httpx.RemoteProtocolError("interrupted")

        self.handler.return_value = httpx.Response(200, stream=BrokenStream())
        await self.send()
        record, = self.records
        self.assertEqual((record.http_status, record.request_status), (200, "upstream_error"))
        self.assertEqual(record.error_code, "RemoteProtocolError")
        self.assertIsNotNone(record.first_output_time)
        self.assertEqual(record.usage_status, "UNKNOWN")
        self.assertEqual(record.settlement_status, "reserved")

    async def test_upstream_http_error_records_code(self):
        self.handler.return_value = httpx.Response(400, json={"error": {"code": "invalid_model"}})
        await self.send()
        record, = self.records
        self.assertEqual((record.http_status, record.error_code), (400, "invalid_model"))
        self.assertEqual(record.settlement_status, "refund")
        self.assertEqual(record.settlement_tokens, -10)

    async def send_asgi(self, send):
        scope = {
            "type": "http", "asgi": {"spec_version": "2.4"}, "method": "POST",
            "path": "/v1/chat/completions", "query_string": b"", "headers": [],
        }

        async def receive():
            return {"type": "http.request", "body": b'{"messages":[],"max_tokens":8}'}

        await app(scope, receive, send)

    async def test_downstream_disconnect_at_yield(self):
        self.handler.return_value = httpx.Response(
            200, content=b'data: {"choices":[{"delta":{"content":"first"}}]}\n\n'
        )

        async def send(message):
            if message["type"] == "http.response.body":
                raise OSError("downstream closed")

        with self.assertRaises(ClientDisconnect):
            await self.send_asgi(send)
        record, = self.records
        self.assertEqual((record.http_status, record.request_status), (200, "client_disconnect"))
        self.assertEqual(record.settlement_status, "reserved")

    async def test_cancel_before_stream_is_not_disconnect(self):
        self.handler.side_effect = asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await self.send()
        record, = self.records
        self.assertEqual((record.request_status, record.error_code), ("cancelled", "cancelled"))
        self.assertIsNone(record.http_status)
        self.assertEqual(record.settlement_status, "refund")

    async def test_stream_cancellation_preserves_engine_error(self):
        class InterruptedStream(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b'data: {"error":{"code":"model_failed"}}\n\n'
                raise asyncio.CancelledError()

        self.handler.return_value = httpx.Response(200, stream=InterruptedStream())
        async def send(message):
            pass

        with self.assertRaises(asyncio.CancelledError):
            await self.send_asgi(send)
        record, = self.records
        self.assertEqual((record.request_status, record.error_code), ("engine_error", "model_failed"))
        self.assertEqual(record.http_status, 200)

    async def test_unclassified_exception_before_headers(self):
        self.handler.side_effect = RuntimeError("unexpected failure")
        response = await self.send()
        record, = self.records
        self.assertEqual(response.status_code, 500)
        self.assertEqual(record.http_status, 500)
        self.assertEqual((record.request_status, record.error_code), ("internal_error", "RuntimeError"))
