
import asyncio
from contextlib import ExitStack, asynccontextmanager, suppress
from dataclasses import asdict
import json
import os
from pathlib import Path
from uuid import uuid4

from anyio import CancelScope, CapacityLimiter, WouldBlock
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
import httpx
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Gauge, disable_created_metrics, generate_latest

from chat_protocol import ChatCompletionError, ChatCompletionErrorResponse
from gateway.auth import Auth, AuthError, AuthResult, extract_api_key
from gateway.rate_limiting import (
    QuotaRejection,
    QuotaReservation,
    TenantQuotaNotConfiguredError,
    TenantRateLimiter,
)
from streaming_response import QueueStreamingResponse
from tokenizer_utils import count_prompt_tokens, load_tokenizer


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.tokenizer = await load_tokenizer()

    digest_map_path = Path(__file__).resolve().with_name("digest_map.json")
    app.state.auth = Auth(str(digest_map_path))

    quota_path = Path(__file__).resolve().with_name("tenant_quotas.json")
    with quota_path.open("r", encoding="utf-8") as f:
        quotas = json.load(f)
    app.state.rate_limiter = TenantRateLimiter(quotas)

    client = httpx.AsyncClient(
        timeout=httpx.Timeout(
            connect=3.0,
            read=60.0,
            write=10.0,
            pool=5.0
        ),
        limits=httpx.Limits(
            max_connections=1000,
            max_keepalive_connections=100,
            keepalive_expiry=30
        )
    )
    app.state.http_client = client
    try:
        yield
    finally:
        await client.aclose()


app = FastAPI(lifespan=lifespan)

upstream_url = os.getenv("UPSTREAM_URL", "http://127.0.0.1:8002/v1/chat/completions")

FORWARDED_HEADERS = ("X-Request-ID", "X-Mock-Fault")

registry = CollectorRegistry()
disable_created_metrics()
running_requests = Gauge(
    "gateway:num_requests_running",
    "Number of requests running",
    registry=registry
)

limiter = CapacityLimiter(int(os.getenv("CONCURRENCY_LIMIT", 500)))

class ConcurrencyMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        
        state = scope.setdefault("state", {})

        with ExitStack() as stack:
            state["cleanup_stack"] = stack
            await self.app(scope, receive, send)
        
app.add_middleware(ConcurrencyMiddleware)


class SSEParser:
    def __init__(self):
        self.buffer = bytearray()
        self.parse_error = 0

    def feed(self, chunk):
        self.buffer.extend(chunk)
        while (pos := self.buffer.find(b"\n\n")) != -1:
            try:
                event = bytes(self.buffer[:pos])
                del self.buffer[:pos + 2]
                if not event.startswith(b"data:"):
                    continue
                data = event[5:].strip()
                if data == b"[DONE]":
                    continue
                result = json.loads(data)
                if not isinstance(result, dict):
                    raise Exception("data should be a dict.")
                yield result
            except Exception:
                self.parse_error += 1

class UpstreamStreamError(Exception):
    pass

async def stream_upstream(response: Response, request_id:str, reservation:QuotaReservation):
    parser = SSEParser()
    usage = None
    usage_status = "UNKNOWN"
    request_status = None
    try:
        async for chunk in response.aiter_bytes():
            for event in parser.feed(chunk):
                if "error" in event:
                    print(f"request_id={request_id} failed with error response")
                    request_status = "error"
                elif event.get("usage") is not None:
                    usage = event["usage"]
                    if event.get("choices") == []:
                        usage_status = "FINAL"
                        reservation.actual_tokens = usage.get("total_tokens")
                    else:
                        usage_status = "PARTIAL"
            yield chunk
        if request_status is None:
            request_status = "success"
    except httpx.HTTPError as ex:
        request_status = "upstream_error"
        print(
            f"request_id={request_id}, upstream_error, "
            f"type={type(ex).__name__}, message={ex}"
        )
        raise UpstreamStreamError(
            f"Upstream error:{type(ex).__name__}"
        )
    except (asyncio.CancelledError, GeneratorExit) as ex:
        request_status = "client_disconnect"
        print(f"request_id={request_id}, interrupted={type(ex).__name__}")
        raise
    except Exception as ex:
        request_status = "internal_error"
        print(f"request_id={request_id}, internal_error={ex!r}")
        raise
    finally:
        with CancelScope(shield=True), suppress(asyncio.CancelledError):
            await response.aclose()
        print(f"request_id={request_id}, request_status={request_status}, "
            f"usage_status={usage_status}, parse_error_cnt={parser.parse_error}")
        if usage is not None:
            print(f"token_usage={usage}")

def quota_error_response(rejection: QuotaRejection) -> JSONResponse:
    bucket = rejection.quota_type.upper()
    details = f"Limit {rejection.limit}, remaining {rejection.remaining}, requested {rejection.requested}."
    if rejection.retry_after is None:
        message = f"Request exceeds {bucket} capacity. {details}"
        if rejection.quota_type == "tpm":
            message += " Shorten the prompt or reduce max_tokens."
        status, error_type, code = 400, "invalid_request_error", "request_too_large"
        headers = {}
    else:
        if rejection.also_limited_by:
            bucket += f" and {rejection.also_limited_by.upper()}"
        message = (
            f"{bucket} rate limit exceeded. {rejection.quota_type.upper()}: {details} "
            f"Retry after {rejection.retry_after} seconds."
        )
        status, error_type, code = 429, "rate_limit_error", "rate_limit_exceeded"
        headers = {"Retry-After": str(rejection.retry_after)}
    return JSONResponse(
        status_code=status,
        headers=headers,
        content={"error": {
            "message": message,
            "type": error_type,
            "param": None,
            "code": code,
            **asdict(rejection),
        }},
    )


@app.post("/v1/chat/completions")
async def proxy(request: Request):
    result = request.app.state.auth.authenticate(request)
    if isinstance(result, AuthError):
        return JSONResponse(
            status_code=401,
            headers={"WWW-Authenticate": "Bearer"},
            content={
                "error": {
                    "message": result.message,
                    "type": "invalid_request_error",
                    "param": None,
                    "code": result.error_code
                    }
                }
        )
    tenant_id = result.tenantId

    # ConcurrencyMiddleware 初始化 request.state.cleanup_stack，
    # 并在整个请求结束（包括流式响应）后统一释放并发名额。
    # 直接调用 proxy() 的单元测试需要自行初始化并管理该 ExitStack。
    stack = request.state.cleanup_stack
    borrower = object()
    try:
        limiter.acquire_on_behalf_of_nowait(borrower)
        stack.callback(
            limiter.release_on_behalf_of, borrower
        )
    except WouldBlock:
        return JSONResponse(
            status_code=503,
            content={
                "error": {
                    "message": "Gateway is overloaded. Please retry later.",
                    "type": "server_error",
                    "param": None,
                    "code": "service_unavailable"
                }
            }
        )

    
    body = await request.body()
    payload = json.loads(body)
    prompt_tokens = await asyncio.to_thread(
        count_prompt_tokens, request.app.state.tokenizer, payload["messages"]
    )
    output_tokens = payload.get("max_tokens", 1024)
    estimated_tokens = prompt_tokens + output_tokens
    try:
        quota_reservation = request.app.state.rate_limiter.admission(
            tenant_id, token_cnt=estimated_tokens
        )
    except TenantQuotaNotConfiguredError:
        print(f"Warinig: No quota is configured for {tenant_id}.")
        return JSONResponse(
            status_code=403,
            content={"error": {
                "message": "No quota is configured for this tenant.",
                "type": "permission_error",
                "param": None,
                "code": "tenant_quota_not_configured",
            }},
        )
    if isinstance(quota_reservation, QuotaRejection):
        return quota_error_response(quota_reservation)

    stack.callback(quota_reservation.settlement)
    if "max_tokens" not in payload:
        payload["max_tokens"] = 1024
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")

    client = request.app.state.http_client
    headers = {
        name: request.headers[name]
        for name in FORWARDED_HEADERS
        if name in request.headers
    }
    headers["Content-Type"] = request.headers.get("Content-Type", "application/json")
    if "X-Request-ID" not in headers:
        headers["X-Request-ID"] = uuid4().hex
    request_id = headers["X-Request-ID"]
    upstream_request = client.build_request(
        "POST",
        url=upstream_url,
        content=body,
        headers=headers,
    )

    try:
        response = await client.send(upstream_request, stream=True)
    except httpx.ConnectError as ex:
        print(f"request_id={request_id}, upstream_connect_error={ex!r}")
        return JSONResponse(
            status_code=502,
            content={
                "error": {
                    "message": "Failed to connect to upstream engine",
                    "type": "server_error",
                    "param": None,
                    "code": "upstream_connect_error"
                    }
                }
        )
    except httpx.PoolTimeout as ex:
        print(f"request_id={request_id}, upstream_connect_error={ex!r}")
        return JSONResponse(
            status_code=503,
            content={
                "error": {
                    "message": "Gateway is overloaded. Please retry later.",
                    "type": "server_error",
                    "param": None,
                    "code": "service_unavailable"
                }
            }
        )
    except httpx.ConnectTimeout as ex:
        print(f"request_id={request_id}, upstream_connect_error={ex!r}")
        return JSONResponse(
            status_code=504,
            content={
                "error": {
                    "message": "Timeout to connect to upstream engine",
                    "type": "server_error",
                    "param": None,
                    "code": "upstream_connect_error"
                }
            }
        )
    except Exception as ex:
        print(f"request_id={request_id}, exception when sending request")
        raise ex

    if response.status_code >= 400:
        try:
            content = await response.aread()
            return Response(
                content=content,
                status_code=response.status_code,
                media_type=response.headers.get("content-type")
            )
        finally:
            await response.aclose()

    quota_reservation.upstream_accepted = True
    return QueueStreamingResponse(
        stream_upstream(response, request_id, quota_reservation),
        media_type="text/event-stream"
    )

@app.get("/metrics")
async def metrics():
    running_requests.set(limiter.borrowed_tokens)
    return Response(
        content=generate_latest(registry),
        headers={"Content-Type": CONTENT_TYPE_LATEST}
    )
