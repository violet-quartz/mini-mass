
import asyncio
from contextlib import asynccontextmanager
import os
from pathlib import Path
from uuid import uuid4

from fastapi import FastAPI, Request
import httpx

from chat_protocol import ChatCompletionRequest, ChatCompletionResponse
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

async def call_upstream(request: Request, body: ChatCompletionRequest):
    client = request.app.state.http_client
    headers = {"X-Request-ID": request.headers.get("X-Request-ID", uuid4().hex)}
    async with client.stream(
        "POST", 
        url=upstream_url,
        json=body.model_dump(exclude_none=True),
        headers=headers
    ) as response:
        async for chunk in response.aiter_bytes():
            yield chunk

    

@app.post("/v1/chat/completions")
async def proxy(
    request: Request,
    body: ChatCompletionRequest):
    #request_id = request.headers.get("X-Request-ID", uuid4().hex)
    return QueueStreamingResponse(
        call_upstream(request, body),
        media_type="text/event-stream"
    )