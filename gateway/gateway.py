
import asyncio
from contextlib import ExitStack, asynccontextmanager, suppress
from dataclasses import asdict
import json
import os
import re
from pathlib import Path
from uuid import uuid4

from anyio import CancelScope, CapacityLimiter, WouldBlock
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
import httpx
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Gauge, disable_created_metrics, generate_latest

from starlette.datastructures import Headers, MutableHeaders
from starlette.requests import ClientDisconnect

from gateway import storage
from gateway.auth import Auth, AuthError
from gateway.rate_limiting import (
    QuotaRejection,
    QuotaReservation,
    TenantQuotaNotConfiguredError,
    TenantRateLimiter,
)
from gateway.request_record import RequestRecord, error_code, now_ms
from streaming_response import QueueStreamingResponse
from tokenizer_utils import count_prompt_tokens, load_tokenizer


@asynccontextmanager
async def lifespan(app: FastAPI):
    await asyncio.to_thread(storage.init_db)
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

FORWARDED_HEADERS = ("X-Mock-Fault",)

registry = CollectorRegistry()
disable_created_metrics()
running_requests = Gauge(
    "gateway:num_requests_running",
    "Number of requests running",
    registry=registry
)

limiter = CapacityLimiter(int(os.getenv("CONCURRENCY_LIMIT", 500)))

CLIENT_REQUEST_ID = re.compile(r"[A-Za-z0-9._:-]{1,128}")


class RequestLifecycleMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if (scope["type"] != "http" or scope["method"] != "POST"
                or scope["path"] != "/v1/chat/completions"):
            await self.app(scope, receive, send)
            return
        
        state = scope.setdefault("state", {})
        headers = Headers(scope=scope)
        record = RequestRecord(request_id=uuid4().hex)
        client_ids = headers.getlist("X-Request-ID")
        if len(client_ids) == 1 and CLIENT_REQUEST_ID.fullmatch(client_ids[0]):
            record.client_request_id = client_ids[0]
        state["record"] = record

        async def wrapped_receive():
            message = await receive()
            if message["type"] == "http.disconnect":
                record.fail_if_unset("client_disconnect")
            return message

        async def wrapped_send(message):
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)["X-Request-ID"] = record.request_id
                record.http_status = message["status"]
            try:
                await send(message)
            except OSError:
                record.fail_if_unset("client_disconnect")
                raise

        try:
            with ExitStack() as stack:
                state["cleanup_stack"] = stack
                await self.app(scope, wrapped_receive, wrapped_send)
        except ClientDisconnect:
            record.fail_if_unset("client_disconnect")
            raise
        except asyncio.CancelledError:
            record.fail_if_unset("cancelled")
            raise
        except Exception as exc:
            record.fail_if_unset("internal_error", type(exc).__name__)
            if record.http_status is None:
                # Starlette's outer ServerErrorMiddleware sends the fallback 500.
                record.http_status = 500
            raise
        finally:
            record.ended_at = now_ms()
            if record.request_status is None:
                record.request_status = "success"
            try:
                with CancelScope(shield=True):
                    await asyncio.to_thread(storage.insert_record, record)
            except Exception as ex:
                print(f"request_id={record.request_id}, failed to insert request record: {ex!r}")


app.add_middleware(RequestLifecycleMiddleware)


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

async def stream_upstream(
    response: httpx.Response, record: RequestRecord, reservation: QuotaReservation
):
    parser = SSEParser()
    try:
        async for chunk in response.aiter_bytes():
            for event in parser.feed(chunk):
                record.observe(event, reservation)
            yield chunk
        if record.request_status is None:
            record.request_status = "success"
    except httpx.HTTPError as ex:
        record.fail_if_unset("upstream_error", type(ex).__name__)
        raise UpstreamStreamError(f"Upstream error: {type(ex).__name__}") from ex
    except (asyncio.CancelledError, GeneratorExit):
        # Closing the generator alone does not establish a downstream disconnect.
        record.fail_if_unset("cancelled")
        raise
    except Exception as ex:
        record.fail_if_unset("internal_error", type(ex).__name__)
        raise
    finally:
        with CancelScope(shield=True), suppress(asyncio.CancelledError):
            await response.aclose()
        print(f"request_id={record.request_id}, request_status={record.request_status}, "
              f"error_code={record.error_code}, usage_status={record.usage_status}, "
              f"parse_error_cnt={parser.parse_error}, prompt_tokens={record.prompt_tokens}, "
              f"completion_tokens={record.completion_tokens}")


def quota_error_response(rejection: QuotaRejection, record: RequestRecord | None = None) -> JSONResponse:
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
    if record is not None:
        record.request_status = "rate_limited"
        record.error_code = code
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


def invalid_request(record: RequestRecord, code: str, message: str, param: str | None = None):
    record.request_status = "invalid_request"
    record.error_code = code
    return JSONResponse(status_code=400, content={"error": {
        "type": "invalid_request_error", "code": code, "message": message, "param": param,
    }})


def reject_json_constant(value: str):
    # Python's JSON decoder otherwise accepts NaN and Infinity.
    raise ValueError(value)


@app.post("/v1/chat/completions")
async def proxy(request: Request):
    record: RequestRecord = request.state.record
    result = request.app.state.auth.authenticate(request)
    if isinstance(result, AuthError):
        record.request_status = "auth_failed"
        record.error_code = result.error_code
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
    record.tenant_id = tenant_id

    # RequestLifecycleMiddleware 初始化 request.state.cleanup_stack，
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
        record.request_status = "concurrency_limited"
        record.error_code = "service_unavailable"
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
    try:
        payload = json.loads(body, parse_constant=reject_json_constant)
    except (ValueError, RecursionError):
        return invalid_request(record, "invalid_json", "Request body must be valid JSON.")
    if not isinstance(payload, dict):
        return invalid_request(record, "invalid_request_body", "Expected a JSON object.")
    if isinstance(payload.get("model"), str):
        record.model = payload["model"]
    if "messages" not in payload:
        return invalid_request(record, "missing_messages", "Missing required field: messages.", "messages")
    messages = payload["messages"]
    if not isinstance(messages, list) or not messages or not all(isinstance(m, dict) for m in messages):
        return invalid_request(record, "invalid_messages", "Expected a non-empty list of messages.", "messages")
    prompt_tokens = await asyncio.to_thread(
        count_prompt_tokens, request.app.state.tokenizer, messages
    )
    output_tokens = payload.get("max_tokens", 1024)
    estimated_tokens = prompt_tokens + output_tokens
    try:
        quota_reservation = request.app.state.rate_limiter.admission(
            tenant_id, token_cnt=estimated_tokens
        )
    except TenantQuotaNotConfiguredError:
        record.request_status = "quota_not_configured"
        record.error_code = "tenant_quota_not_configured"
        print(f"Warning: No quota is configured for {tenant_id}.")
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
        return quota_error_response(quota_reservation, record)

    record.reserved_tokens = quota_reservation.estimated_tokens
    stack.callback(record.settle, quota_reservation)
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
    headers["X-Request-ID"] = record.request_id
    request_id = headers["X-Request-ID"]
    upstream_request = client.build_request(
        "POST",
        url=upstream_url,
        content=body,
        headers=headers,
    )

    try:
        response = await client.send(upstream_request, stream=True)
    except httpx.HTTPError as ex:
        record.request_status = "upstream_error"
        if isinstance(ex, httpx.PoolTimeout):
            status, code, message = 503, "service_unavailable", "Gateway is overloaded. Please retry later."
        elif isinstance(ex, httpx.TimeoutException):
            status, code, message = 504, "upstream_timeout", "Upstream request timed out."
        else:
            status, code, message = 502, "upstream_connect_error", "Failed to connect to upstream engine"
        record.error_code = code
        print(f"request_id={request_id}, upstream_error={ex!r}")
        return JSONResponse(
            status_code=status,
            content={"error": {"message": message, "type": "server_error", "param": None, "code": code}},
        )

    if response.status_code >= 400:
        try:
            record.request_status = "upstream_error"
            record.error_code = f"http_{response.status_code}"
            content = await response.aread()
            with suppress(ValueError):
                record.error_code = error_code(response.json(), record.error_code)
            return Response(
                content=content,
                status_code=response.status_code,
                media_type=response.headers.get("content-type")
            )
        finally:
            await response.aclose()

    quota_reservation.upstream_accepted = True
    return QueueStreamingResponse(
        stream_upstream(response, record, quota_reservation),
        media_type="text/event-stream"
    )

@app.get("/metrics")
async def metrics():
    running_requests.set(limiter.borrowed_tokens)
    return Response(
        content=generate_latest(registry),
        headers={"Content-Type": CONTENT_TYPE_LATEST}
    )
