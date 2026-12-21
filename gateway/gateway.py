
import asyncio
from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
from uuid import uuid4

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
import httpx

from streaming_response import QueueStreamingResponse


@asynccontextmanager
async def lifespan(app: FastAPI):
    from transformers import AutoTokenizer
    
    default_tokenizer = Path(__file__).resolve().parents[1] / "tokenizers" / "Qwen3-8B"
    tokenizer_name = os.getenv("MOCK_TOKENIZER", str(default_tokenizer))
    app.state.tokenizer = await asyncio.to_thread(
        AutoTokenizer.from_pretrained, tokenizer_name
    )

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


class SSEParser:
    def __init__(self):
        self.buffer = bytearray()

    def feed(self, chunk):
        self.buffer.extend(chunk)
        while (pos := self.buffer.find(b"\n\n")) != -1:
            event = bytes(self.buffer[:pos])
            del self.buffer[:pos + 2]
            if not event.startswith(b"data:"):
                continue
            data = event[5:].strip()
            if data == b"[DONE]":
                continue
            yield json.loads(data)

class UpstreamStreamError(Exception):
    pass

async def stream_upstream(response: Response, request_id:str):
    parser = SSEParser()
    usage = None
    usage_status = "UNKNOWN"
    try:
        async for chunk in response.aiter_bytes():
            try:
                for event in parser.feed(chunk):
                    if "error" in event:
                        print(f"request_id={request_id} failed with error response")
                    elif event.get("usage") is not None:
                        usage = event["usage"]
                        usage_status = "PARTIAL"
            except Exception as ex:
                print(f"request_id={request_id}, error happened in SSEParser: {ex}")
            yield chunk
        if usage is not None:
            usage_status = "FINAL"
    except httpx.HTTPError as ex:
        print(
            f"request_id={request_id}, upstream_error, "
            f"type={type(ex).__name__}, message={ex}"
        )
        raise UpstreamStreamError(
            f"Upstream error:{type(ex).__name__}"
        )
    except (asyncio.CancelledError, GeneratorExit) as ex:
        print(f"request_id={request_id}, interrupted={type(ex).__name__}")
        raise
    except Exception as ex:
        print(f"request_id={request_id}, internel_error={ex!r}")
        raise
    finally:
        await response.aclose()
        if usage is not None:
            print(f"Token usage of {request_id} is {usage}")

@app.post("/v1/chat/completions")
async def proxy(request: Request):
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
        content=await request.body(),
        headers=headers,
    )

    try:
        response = await client.send(upstream_request, stream=True)
    except httpx.ConnectError as ex:
        print(f"request_id={request_id}, upstream_connect_error={ex!r}")
        return JSONResponse(
            status_code=502,
            content={
                "message": "Failed to connect to upstream engine",
                "type": "server_error",
                "param": None,
                "code": "upstream_connect_error"
            }
        )
    except httpx.ConnectTimeout as ex:
        print(f"request_id={request_id}, upstream_connect_error={ex!r}")
        return JSONResponse(
            status_code=504,
            content={
                "message": "Timeout tot connect to upstream engine",
                "type": "server_error",
                "param": None,
                "code": "upstream_connect_error"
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
    return QueueStreamingResponse(
        stream_upstream(response, request_id),
        media_type="text/event-stream"
    )
