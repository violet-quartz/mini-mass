import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from fastapi import Request

from gateway.auth import Auth, AuthError, AuthResult


class AuthTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "digest_map.json"
        keys = {"sk-Ab_1-x": "tenant_01", "sk-other": "tenant_02"}
        mapping = {hashlib.sha256(k[3:].encode()).hexdigest(): v for k, v in keys.items()}
        self.path.write_text(json.dumps(mapping), encoding="utf-8")
        self.auth = Auth(str(self.path))

    def authenticate(self, *values):
        headers = [(b"authorization", value.encode()) for value in values]
        return self.auth.authenticate(Request({"type": "http", "headers": headers}))

    def assert_auth_error(self, code, *values):
        result = self.authenticate(*values)
        self.assertIsInstance(result, AuthError)
        self.assertEqual(result.error_code, code)

    def test_digest_resolves_correct_tenant(self):
        for header, tenant in [("Bearer sk-Ab_1-x", "tenant_01"), ("bEaReR  sk-other", "tenant_02")]:
            with self.subTest(header=header):
                result = self.authenticate(header)
                self.assertIsInstance(result, AuthResult)
                self.assertEqual(result.tenantId, tenant)

    def test_missing_header(self):
        self.assert_auth_error("missing_api_key")

    def test_duplicate_headers(self):
        self.assert_auth_error("invalid_auth_scheme", "Bearer sk-Ab_1-x", "Bearer sk-other")

    def test_invalid_format(self):
        for header in ("", "Basic sk-other", "Bearer abc", "Bearer SK-other",
                       "Bearer sk-", "Bearer sk-other extra", "Bearer sk-!"):
            with self.subTest(header=header):
                self.assert_auth_error("invalid_auth_scheme", header)

    def test_unknown_or_case_changed_key(self):
        for key in ("sk-missing", "sk-ab_1-x"):
            with self.subTest(key=key):
                self.assert_auth_error("invalid_api_key", f"Bearer {key}")

    def test_invalid_json_fails_at_load(self):
        self.path.write_text("{", encoding="utf-8")
        with self.assertRaises(json.JSONDecodeError):
            Auth(str(self.path))
