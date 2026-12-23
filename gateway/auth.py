import hashlib
import json
import re
from dataclasses import dataclass

from fastapi import Request


BEARER_PATTERN = re.compile(r"(?i:Bearer) +sk-([A-Za-z0-9_-]+)", re.ASCII)


def extract_api_key(authorization: str) -> str | None:
    match = BEARER_PATTERN.fullmatch(authorization)
    return match.group(1) if match else None


@dataclass
class AuthError:
    error_code: str
    message: str


@dataclass
class AuthResult:
    tenantId: str


class Auth:
    def __init__(self, digest_map_file: str):
        with open(digest_map_file, "r", encoding="utf-8") as f:
            self.digest_map = json.load(f)

    def authenticate(self, request: Request) -> AuthError | AuthResult:
        authorization = request.headers.getlist("Authorization")
        if not authorization:
            return AuthError(
                error_code="missing_api_key",
                message="Missing Authorization header",
            )
        api_key = extract_api_key(authorization[0]) if len(authorization) == 1 else None
        if api_key is None:
            return AuthError(
                error_code="invalid_auth_scheme",
                message="Expected Bearer authentication with api key",
            )
        digest = hashlib.sha256(api_key.encode()).hexdigest()
        tenant_id = self.digest_map.get(digest)
        if tenant_id is None:
            return AuthError(error_code="invalid_api_key", message="Invalid API Key")
        return AuthResult(tenantId=tenant_id)
