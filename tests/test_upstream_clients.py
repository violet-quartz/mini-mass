import os
import unittest
from unittest.mock import patch

import httpx
from fastapi import FastAPI

from gateway.gateway import lifespan


class UpstreamClientTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.app = FastAPI()
        self.enterContext(patch("gateway.storage.init_db"))
        self.enterContext(patch("gateway.gateway.load_tokenizer"))
        self.enterContext(patch.dict(os.environ))
        os.environ.pop("UPSTREAM_CLIENT_COUNT", None)

    async def test_rotation_limits_and_shutdown(self):
        for count in (4, 1, 3):
            with self.subTest(count=count):
                if count != 4:
                    os.environ["UPSTREAM_CLIENT_COUNT"] = str(count)
                with patch("gateway.gateway.httpx.AsyncClient", wraps=httpx.AsyncClient) as create:
                    async with lifespan(self.app):
                        rotation = self.app.state.http_clients
                        clients = [next(rotation) for _ in range(count)]
                        self.assertEqual(len(set(clients)), count)
                        self.assertEqual([next(rotation) for _ in range(count)], clients)
                        self.assertTrue(all(not client.is_closed for client in clients))
                        limits = [call.kwargs["limits"] for call in create.call_args_list]
                        self.assertEqual(sum(x.max_connections for x in limits), 1000)
                        self.assertEqual(sum(x.max_keepalive_connections for x in limits), 100)
                    self.assertTrue(all(client.is_closed for client in clients))

    async def test_partial_startup_closes_previous_clients(self):
        client = httpx.AsyncClient()
        with patch("gateway.gateway.httpx.AsyncClient", side_effect=[client, RuntimeError("startup")]):
            with self.assertRaisesRegex(RuntimeError, "startup"):
                async with lifespan(self.app):
                    self.fail("startup should fail")
        self.assertTrue(client.is_closed)

    async def test_invalid_count(self):
        for count in ("0", "-1", "1001"):
            os.environ["UPSTREAM_CLIENT_COUNT"] = count
            with self.assertRaisesRegex(ValueError, "UPSTREAM_CLIENT_COUNT"):
                async with lifespan(self.app):
                    self.fail("invalid client count")
