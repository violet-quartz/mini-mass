from itertools import cycle
import asyncio
import json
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
            self.assertEqual(columns, {f.name for f in fields(RequestRecord)})


    def test_get_record_by_gateway_id(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "gateway.db"
            storage.init_db(path)
            record = RequestRecord(
                "gateway-id", client_request_id="client-id", http_status=200,
                request_status="success", start_at=100, ended_at=120,
            )
            storage.insert_record(record, path)
            self.assertEqual(storage.get_record("gateway-id", path), record)
            self.assertIsNone(storage.get_record("client-id", path))

    def test_only_internal_id_is_unique(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "gateway.db"
            storage.init_db(path)
            record = RequestRecord("one", client_request_id="shared", request_status="success", ended_at=123)
            storage.insert_record(record, path)
            storage.insert_record(replace(record, request_status="internal_error"), path)
            storage.insert_record(replace(record, request_id="two"), path)
            with closing(sqlite3.connect(path)) as conn:
                rows = conn.execute("""
                    SELECT request_id, request_status FROM request_records
                    WHERE client_request_id = 'shared' ORDER BY request_id
                """).fetchall()
            self.assertEqual(rows, [("one", "success"), ("two", "success")])

    def test_migration_preserves_duplicate_legacy_ids(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "gateway.db"
            with closing(sqlite3.connect(path)) as conn, conn:
                conn.execute("""
                    CREATE TABLE request_records (
                        id INTEGER PRIMARY KEY, request_id TEXT NOT NULL, tenant_id TEXT,
                        model TEXT, http_status INTEGER, error_code TEXT, request_status TEXT,
                        usage_status TEXT, prompt_tokens INTEGER, completion_tokens INTEGER,
                        reserved_tokens INTEGER, settlement_status TEXT, settlement_tokens INTEGER,
                        start_at INTEGER, first_output_time INTEGER, ended_at INTEGER
                    )
                """)
                conn.executemany("""
                    INSERT INTO request_records
                    (request_id, request_status, usage_status, settlement_status, start_at, ended_at)
                    VALUES ('shared', 'success', 'FINAL', 'reduction', ?, 3)
                """, [(1,), (2,)])
            storage.init_db(path)
            storage.init_db(path)
            with closing(sqlite3.connect(path)) as conn:
                rows = conn.execute("""
                    SELECT request_id, client_request_id, settlement_status, start_at
                    FROM request_records ORDER BY start_at
                """).fetchall()
            self.assertEqual(len({row[0] for row in rows}), 2)
            self.assertEqual([row[1:] for row in rows],
                             [("shared", "extra_charge", 1), ("shared", "extra_charge", 2)])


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
        upstream_client = await self.enterAsyncContext(httpx.AsyncClient(
            transport=httpx.MockTransport(self.handler)
        ))
        state.http_clients = cycle([upstream_client])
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

    async def test_gateway_timing(self):
        self.handler.return_value = httpx.Response(200, content=(
            b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n'
            b'data: {"choices":[{"delta":{"content":"hello"}}]}\n\n'
            b'data: [DONE]\n\n'
        ))
        with patch("builtins.print") as log:
            response = await self.send()
        row = json.loads(log.call_args.args[0])
        self.assertEqual(row["request_id"], response.headers["X-Request-ID"])
        self.assertTrue(row["insert_ok"])
        ms = row["timing_ms"]
        self.assertTrue(all(value >= 0 for value in ms.values()))
        self.assertAlmostEqual(ms["gateway_ttft"],
                               ms["before_upstream"] + ms["upstream_wait"] + ms["forward"])
        self.assertAlmostEqual(ms["upstream_wait"], ms["to_headers"] + ms["headers_to_output"])
        self.assertAlmostEqual(ms["insert_total"],
                               ms["worker_wait"] + ms["sqlite_write"] + ms["loop_resume"])

    async def test_missing_output_and_failed_insert(self):
        self.handler.return_value = httpx.Response(200, content=b'data: [DONE]\n\n')
        with patch.object(storage, "insert_record", side_effect=sqlite3.Error("locked")), \
                patch("builtins.print") as log:
            await self.send()
        row = json.loads(log.call_args.args[0])
        self.assertFalse(row["insert_ok"])
        ms = row["timing_ms"]
        self.assertIsNone(ms["upstream_wait"])
        self.assertIsNone(ms["forward"])
        self.assertIsNone(ms["gateway_ttft"])
        self.assertGreaterEqual(ms["sqlite_write"], 0)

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
        self.assertEqual(record.client_request_id, "original")
        self.assertNotEqual(record.request_id, "original")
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
        self.assertCountEqual([(r.client_request_id, r.model) for r in self.records], [("a", "a"), ("b", "b")])
        for record in self.records:
            self.assertEqual((record.settlement_status, record.settlement_tokens), ("extra_charge", 2))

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
            return {"type": "http.request", "body": b'{"messages":[{"role":"user","content":"hi"}],"max_tokens":8}'}

        await app(scope, receive, send)

    async def test_disconnect_before_stream_starts_closes_upstream(self):
        response = httpx.Response(200, stream=httpx.ByteStream(b"data: [DONE]\n\n"))
        self.handler.return_value = response

        async def send(message):
            self.assertEqual(message["type"], "http.response.start")
            raise OSError("downstream closed")

        with self.assertRaises(ClientDisconnect):
            await self.send_asgi(send)
        self.assertTrue(response.is_closed)
        self.assertFalse(response.is_stream_consumed)
        record, = self.records
        self.assertEqual(record.request_status, "client_disconnect")

    async def test_stream_cancellation_closes_upstream(self):
        class InterruptedStream(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b'data: {"choices":[{"delta":{"content":"first"}}]}\n\n'
                raise asyncio.CancelledError()

        response = httpx.Response(200, stream=InterruptedStream())
        self.handler.return_value = response

        async def send(message):
            pass

        with self.assertRaises(asyncio.CancelledError):
            await self.send_asgi(send)
        self.assertTrue(response.is_closed)
        record, = self.records
        self.assertEqual((record.request_status, record.error_code), ("cancelled", "cancelled"))

    async def test_downstream_disconnect_at_yield(self):
        self.handler.return_value = httpx.Response(
            200, content=b'data: {"choices":[{"delta":{"content":"first"}}]}\n\n'
        )

        async def send(message):
            if message["type"] == "http.response.body":
                raise OSError("downstream closed")

        with patch("builtins.print") as log, self.assertRaises(ClientDisconnect):
            await self.send_asgi(send)
        ms = json.loads(log.call_args.args[0])["timing_ms"]
        self.assertIsNotNone(ms["upstream_wait"])
        self.assertIsNone(ms["forward"])
        self.assertIsNone(ms["gateway_ttft"])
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

    async def test_repeated_client_id_is_only_for_correlation(self):
        self.handler.side_effect = lambda req: httpx.Response(200, content=b'data: [DONE]\n\n')
        for _ in range(2):
            response = await self.send(headers={"X-Request-ID": "same"})
            record = self.records[-1]
            self.assertEqual(record.client_request_id, "same")
            self.assertRegex(record.request_id, r"^[a-f0-9]{32}$")
            self.assertEqual(response.headers["X-Request-ID"], record.request_id)
            self.assertEqual(self.handler.call_args.args[0].headers["X-Request-ID"], record.request_id)
        self.assertNotEqual(self.records[0].request_id, self.records[1].request_id)

    async def test_client_id_validation(self):
        for values, expected in [
            (["a" * 128], "a" * 128), (["a" * 129], None),
            (["invalid id"], None), (["a", "b"], None), (["a:b.c_1-2"], "a:b.c_1-2"),
        ]:
            with self.subTest(values=values):
                await self.send(max_tokens=101, headers=[("X-Request-ID", v) for v in values])
                self.assertEqual(self.records[-1].client_request_id, expected)
                self.assertEqual(self.records[-1].request_status, "rate_limited")

    async def test_invalid_requests_are_recorded_as_client_errors(self):
        for body, code in [
            (b'{', "invalid_json"), (b'\xff', "invalid_json"), (b'NaN', "invalid_json"),
            (b'[]', "invalid_request_body"), (b'{"model":"test"}', "missing_messages"),
            (b'{"messages":null}', "invalid_messages"), (b'{"messages":[]}', "invalid_messages"),
        ]:
            with self.subTest(body=body):
                response = await self.client.post("/v1/chat/completions", content=body)
                self.assertEqual(response.status_code, 400)
                self.assertEqual(response.json()["error"]["code"], code)
                record = self.records[-1]
                self.assertEqual((record.http_status, record.request_status), (400, "invalid_request"))
                self.assertEqual(record.error_code, code)
                self.assertIsNone(record.reserved_tokens)
        app.state.tokenizer.apply_chat_template.assert_not_called()
        self.handler.assert_not_called()
