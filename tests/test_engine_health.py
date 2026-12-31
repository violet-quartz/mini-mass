import asyncio
import signal
import unittest
from unittest.mock import AsyncMock, patch

import httpx

from mock_engine import mock_engine as engine


class EngineHealthTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = await self.enterAsyncContext(httpx.AsyncClient(
            transport=httpx.ASGITransport(app=engine.app), base_url="http://engine"
        ))
        self.enterContext(patch.object(engine, "startup_seconds", 0))

    async def check_unavailable(self, status):
        response = await self.client.get("/health")
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.content, b"")
        self.assertEqual(engine.app.state.status, status)
        response = await self.chat()
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json()["error"]["code"], "engine_not_ready")

    async def chat(self):
        return await self.client.post(
            "/v1/chat/completions", headers={"X-Request-ID": "test"},
            json={"model": "mock", "messages": [], "stream": True},
        )

    async def wait_until_initialized(self):
        async with asyncio.timeout(2):
            while engine.app.state.status == engine.EngineStatus.STARTING:
                await asyncio.sleep(0)

    async def test_starting_then_healthy(self):
        self.enterContext(patch.object(engine, "load_tokenizer", return_value=object()))

        async def output(*args):
            yield "data: [DONE]\n\n"

        self.enterContext(patch.object(engine, "generate_output", output))
        with patch.object(engine, "startup_seconds", 60):
            async with engine.lifespan(engine.app):
                await self.check_unavailable("starting")

        async with engine.lifespan(engine.app):
            await self.wait_until_initialized()
            response = await self.client.get("/health")
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.content, b"")
            self.assertEqual(engine.app.state.status, engine.EngineStatus.HEALTHY)
            response = await self.chat()
            self.assertEqual(response.status_code, 200)
            self.assertIn("[DONE]", response.text)

    async def test_load_failure_propagates_before_startup(self):
        self.enterContext(patch.object(engine, "load_tokenizer", side_effect=RuntimeError("failed")))
        with self.assertRaisesRegex(RuntimeError, "failed"):
            async with engine.lifespan(engine.app):
                self.fail("startup should fail before serving requests")

    async def test_background_failure_requests_shutdown(self):
        self.enterContext(patch.object(engine, "load_tokenizer", return_value=object()))
        stop = self.enterContext(patch.object(engine.signal, "raise_signal"))
        with patch.object(engine, "asyncio") as tasks:
            tasks.sleep = AsyncMock(side_effect=RuntimeError("failed"))
            with self.assertLogs(engine.__name__, level="ERROR"):
                await engine.initialize_engine(engine.app)
        stop.assert_called_once_with(signal.SIGTERM)
        await self.check_unavailable("unhealthy")

    async def test_shutdown_cancels_initialization(self):
        self.enterContext(patch.object(engine, "load_tokenizer", return_value=object()))
        self.enterContext(patch.object(engine, "startup_seconds", 60))
        stop = self.enterContext(patch.object(engine.signal, "raise_signal"))
        async with engine.lifespan(engine.app):
            await asyncio.sleep(0)
            await self.check_unavailable("starting")
        stop.assert_not_called()
        self.assertEqual(engine.app.state.status, engine.EngineStatus.STARTING)
