from itertools import cycle
import json
import unittest
from unittest.mock import Mock, patch

import httpx
from starlette.datastructures import State

from gateway.auth import AuthResult
from gateway.gateway import app, limiter, quota_error_response
from gateway.rate_limiting import QuotaRejection, TenantRateLimiter


class GatewayRateLimitTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.enterContext(patch("gateway.storage.insert_record"))
        self.limits = TenantRateLimiter(
            {"tenant_03": {"rpm": 60, "tpm": 50_000}}, clock=lambda: 1000.0
        )
        state = State()
        state.rate_limiter = self.limits
        state.auth = Mock()
        state.auth.authenticate.return_value = AuthResult(tenantId="tenant_03")
        state.tokenizer = Mock()
        state.tokenizer.apply_chat_template.return_value = [1] * 10
        self.enterContext(patch.object(app, "state", state))
        self.client = await self.enterAsyncContext(httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://gateway"
        ))

    async def send(self, max_tokens):
        return await self.client.post("/v1/chat/completions", json={
            "messages": [{"role": "user", "content": "你好"}],
            "max_tokens": max_tokens,
            "stream": True,
        })

    async def test_authenticated_tenant_without_quota(self):
        app.state.auth.authenticate.return_value = AuthResult(tenantId="unconfigured")
        upstream_client = Mock()
        app.state.http_clients = cycle([upstream_client])
        before = limiter.borrowed_tokens
        response = await self.send(20)
        self.assertEqual(response.status_code, 403)
        self.assertEqual(response.json()["error"]["code"], "tenant_quota_not_configured")
        self.assertNotIn("retry-after", response.headers)
        upstream_client.send.assert_not_called()
        self.assertEqual(limiter.borrowed_tokens, before)

    async def test_oversized_prompt_plus_output_takes_priority_over_rpm(self):
        for _ in range(60):
            self.limits.admission("tenant_03", 1)
        response = await self.send(49_991)
        self.assertEqual(response.status_code, 400)
        self.assertNotIn("retry-after", response.headers)
        error = response.json()["error"]
        self.assertEqual(error["code"], "request_too_large")
        self.assertEqual(error["quota_type"], "tpm")
        self.assertEqual(error["limit"], 50_000)
        self.assertEqual(error["requested"], 50_001)

    async def test_tpm_wait_is_rounded_up(self):
        self.limits.admission("tenant_03", 49_000)
        response = await self.send(1990)
        self.assertEqual(response.status_code, 429)
        self.assertEqual(response.headers["retry-after"], "2")
        error = response.json()["error"]
        self.assertEqual(error["quota_type"], "tpm")
        self.assertEqual(error["remaining"], 1000)
        self.assertEqual(error["requested"], 2000)

    async def test_rpm_wait(self):
        for _ in range(60):
            self.limits.admission("tenant_03", 1)
        response = await self.send(20)
        self.assertEqual(response.status_code, 429)
        self.assertEqual(response.headers["retry-after"], "1")
        self.assertEqual(response.json()["error"]["quota_type"], "rpm")


class QuotaErrorResponseTests(unittest.TestCase):
    def test_permanent_rejection_has_no_retry_header(self):
        response = quota_error_response(QuotaRejection(
            quota_type="tpm", limit=600, remaining=600, requested=601, retry_after=None
        ))
        self.assertEqual(response.status_code, 400)
        self.assertNotIn("Retry-After", response.headers)
        error = json.loads(response.body)["error"]
        self.assertEqual(error["code"], "request_too_large")
        self.assertIsNone(error["retry_after"])
        self.assertIn("max_tokens", error["message"])

    def test_temporary_rejection_includes_wait_and_both_buckets(self):
        response = quota_error_response(QuotaRejection(
            quota_type="rpm", limit=4, remaining=0, requested=1,
            retry_after=15, also_limited_by="tpm",
        ))
        self.assertEqual(response.status_code, 429)
        self.assertEqual(response.headers["Retry-After"], "15")
        error = json.loads(response.body)["error"]
        self.assertEqual(error["code"], "rate_limit_exceeded")
        self.assertEqual(error["retry_after"], 15)
        self.assertEqual(error["quota_type"], "rpm")
        self.assertEqual(error["also_limited_by"], "tpm")
