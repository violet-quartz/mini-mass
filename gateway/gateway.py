
import asyncio
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from dataclasses import asdict
import json
import os
import re
from pathlib import Path
from uuid import uuid4

from anyio import CancelScope, CapacityLimiter, WouldBlock, move_on_after
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
import httpx
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Gauge, disable_created_metrics, generate_latest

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
from gateway.request_record import RequestRecord, error_code, has_output, now_ms
from gateway.stream_timeout import (
    StreamTimeout, StreamTimeoutError, TimeoutConfig, timeout_error, timeout_event,
)
from streaming_response import QueueStreamingResponse
from tokenizer_utils import count_prompt_tokens, load_tokenizer


TIMEOUTS = TimeoutConfig.from_env()
MAX_SSE_EVENT_BYTES = int(os.getenv("MAX_SSE_EVENT_BYTES", 256 * 1024))
MAX_DRAIN_BYTES = int(os.getenv("MAX_DRAIN_BYTES", 64 * 1024))
if MAX_SSE_EVENT_BYTES <= 0 or MAX_DRAIN_BYTES <= 0:
    raise ValueError("MAX_SSE_EVENT_BYTES and MAX_DRAIN_BYTES must be positive")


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
            read=max(60.0, TIMEOUTS.total + 1),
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
drain_timeouts = Counter(
    "gateway:upstream_drain_timeout_total",
    "Upstream HTTP responses that timed out draining after [DONE].",
    registry=registry,
)
running_requests = Gauge(
    "gateway:num_requests_running",
    "Number of requests running",
    registry=registry
)

limiter = CapacityLimiter(int(os.getenv("CONCURRENCY_LIMIT", 500)))

CLIENT_REQUEST_ID = re.compile(r"[A-Za-z0-9._:-]{1,128}")


async def close_upstream(response: httpx.Response):
    if not response.is_closed:
        with CancelScope(shield=True), suppress(asyncio.CancelledError):
            await response.aclose()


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

        streaming = False
        finished = False

        async def wrapped_send(message):
            nonlocal streaming, finished
            if message["type"] == "http.response.start":
                outgoing = MutableHeaders(scope=message)
                outgoing["X-Request-ID"] = record.request_id
                streaming = outgoing.get("content-type", "").startswith("text/event-stream")
                record.http_status = message["status"]
            try:
                await send(message)
                if message["type"] == "http.response.body" and not message.get("more_body", False):
                    finished = True
            except OSError:
                record.fail_if_unset("client_disconnect")
                raise

        try:
            async with AsyncExitStack() as stack:
                state["cleanup_stack"] = stack
                with move_on_after(TIMEOUTS.total) as total:
                    await self.app(scope, wrapped_receive, wrapped_send)
                if total.cancel_called and not finished and record.request_status != "client_disconnect":
                    # Only a provisional cancellation can be reclassified by this deadline.
                    if record.request_status == "cancelled":
                        record.request_status = record.error_code = "total_timeout"
                    else:
                        record.fail_if_unset("total_timeout")
                    # Bound the last write even if the downstream connection is stalled.
                    with move_on_after(1):
                        if record.http_status is None:
                            error = JSONResponse(timeout_error("total_timeout"), status_code=504)
                            await error(scope, wrapped_receive, wrapped_send)
                        elif streaming:
                            # A peer can send [DONE] yet stall before the HTTP terminator.
                            parser = state.get("sse_parser")
                            terminal = record.request_status != "total_timeout" or (
                                parser is not None and parser.done
                            )
                            await wrapped_send({
                                "type": "http.response.body",
                                "body": b"" if terminal else timeout_event("total_timeout"),
                                "more_body": False,
                            })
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
            parser = state.get("sse_parser")
            print(f"request_id={record.request_id}, request_status={record.request_status}, "
                  f"error_code={record.error_code}, usage_status={record.usage_status}, "
                  f"parse_error_cnt={parser.parse_error if parser else 0}, prompt_tokens={record.prompt_tokens}, "
                  f"completion_tokens={record.completion_tokens}")
            try:
                with CancelScope(shield=True):
                    await asyncio.to_thread(storage.insert_record, record)
            except Exception as ex:
                print(f"request_id={record.request_id}, failed to insert request record: {ex!r}")


app.add_middleware(RequestLifecycleMiddleware)


class SSEEventTooLarge(Exception):
    pass


class SSEParser:
    boundary = re.compile(rb"\r?\n\r?\n")

    def __init__(self, max_event_bytes: int = MAX_SSE_EVENT_BYTES):
        if max_event_bytes <= 0:
            raise ValueError("max_event_bytes must be positive")
        self.max_event_bytes = max_event_bytes
        self.buffer = bytearray()
        self.parse_error = 0
        self.done = False
        self.trailing_bytes = 0

    def _parse(self, frame):
        if not frame.startswith(b"data:"):
            return None
        data = frame[5:].strip()
        if data == b"[DONE]":
            self.done = True
            return None
        try:
            result = json.loads(data)
            if isinstance(result, dict):
                return result
        except (ValueError, RecursionError):
            pass
        self.parse_error += 1
        return None

    def frames(self, chunk):
        if self.done:
            return
        offset = 0
        while offset < len(chunk):
            # At most three bytes of the previous input can start a split CRLF pair.
            start = max(0, len(self.buffer) - 3)
            end = min(len(chunk), offset + self.max_event_bytes - len(self.buffer))
            self.buffer.extend(memoryview(chunk)[offset:end])
            offset = end
            while match := self.boundary.search(self.buffer, start):
                frame = bytes(self.buffer[:match.end()])
                del self.buffer[:match.end()]
                start = 0
                event = self._parse(frame)
                if self.done:
                    self.trailing_bytes = len(self.buffer) + len(chunk) - offset
                    self.buffer.clear()
                    yield frame, event
                    return
                yield frame, event
            # A full buffer without a delimiter cannot fit a complete event.
            if len(self.buffer) == self.max_event_bytes:
                self.buffer.clear()
                self.parse_error += 1
                raise SSEEventTooLarge(self.max_event_bytes)

    def feed(self, chunk):
        for _, event in self.frames(chunk):
            if event is not None:
                yield event


class UpstreamStreamError(Exception):
    pass


async def drain_upstream(iterator, trailing_bytes: int, timeout: float):
    """Best-effort HTTP connection reuse after the terminal SSE event."""
    if trailing_bytes >= MAX_DRAIN_BYTES:
        return
    try:
        with move_on_after(timeout) as drain:
            async for chunk in iterator:
                trailing_bytes += len(chunk)
                if trailing_bytes >= MAX_DRAIN_BYTES:
                    return
                # Buffered reads may complete without yielding to the deadline.
                await asyncio.sleep(0)
        if drain.cancel_called:
            drain_timeouts.inc()
    except httpx.HTTPError:
        # The client already received [DONE]. The caller closes the broken response.
        return


async def stream_upstream(
    response: httpx.Response, record: RequestRecord, reservation: QuotaReservation,
    timer: StreamTimeout, parser: SSEParser,
):
    iterator = response.aiter_bytes().__aiter__()
    try:
        while True:
            try:
                # Yield to cancellation even when the upstream has buffered many events.
                await asyncio.sleep(0)
                with timer.reading():
                    chunk = await anext(iterator)
            except StopAsyncIteration:
                break
            for frame, event in parser.frames(chunk):
                if event is not None:
                    record.observe(event, reservation)
                    if has_output(event):
                        timer.on_output()
                with timer.forwarding():
                    yield frame
                if parser.done:
                    # Commit the business result before best-effort transport cleanup.
                    if record.request_status is None:
                        record.request_status = "success"
                    await drain_upstream(iterator, parser.trailing_bytes, timer.config.drain)
                    return
        if parser.buffer:
            yield bytes(parser.buffer)
        if record.request_status is None:
            record.request_status = "success"
    except SSEEventTooLarge:
        record.fail_if_unset("upstream_error", "sse_event_too_large")
        await close_upstream(response)
        if record.error_code == "sse_event_too_large":
            error = {"error": {
                "message": f"Upstream SSE event exceeds {parser.max_event_bytes} bytes.",
                "type": "server_error", "param": None, "code": "sse_event_too_large",
            }}
            yield f"data: {json.dumps(error)}\n\n".encode()
    except StreamTimeoutError as exc:
        record.fail_if_unset(exc.code)
        await close_upstream(response)
        if record.request_status == exc.code:
            yield timeout_event(exc.code)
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
        await close_upstream(response)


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
    # 直接调用 proxy() 的单元测试需要自行初始化并管理该 AsyncExitStack。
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

    timer = StreamTimeout(TIMEOUTS)
    try:
        with timer.reading():
            response = await client.send(upstream_request, stream=True)
            # Also cover cancellation before the response generator starts.
            stack.push_async_callback(close_upstream, response)
    except StreamTimeoutError as exc:
        record.fail_if_unset(exc.code)
        return JSONResponse(timeout_error(exc.code), status_code=504)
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
            await close_upstream(response)

    quota_reservation.upstream_accepted = True
    request.state.sse_parser = SSEParser(MAX_SSE_EVENT_BYTES)
    return QueueStreamingResponse(
        stream_upstream(response, record, quota_reservation, timer, request.state.sse_parser),
        media_type="text/event-stream"
    )

@app.get("/metrics")
async def metrics():
    running_requests.set(limiter.borrowed_tokens)
    return Response(
        content=generate_latest(registry),
        headers={"Content-Type": CONTENT_TYPE_LATEST}
    )
