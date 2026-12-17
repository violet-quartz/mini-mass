import asyncio
import os
import time
from typing import Literal, List

from fastapi import FastAPI
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field, field_serializer

app = FastAPI()

ttft = float(os.getenv("MOCK_TTFT_SECONDS", "1.0"))
tpot = float(os.getenv("MOCK_TPOT_SECONDS", "0.02"))

class ChatMessage(BaseModel):
    role: Literal["system", "user", "assistant"]
    content: str

class StreamOptions(BaseModel):
    include_usage: bool = True
    continuous_usage_stats: bool = True


class ChatCompletionRequest(BaseModel):
    model: str
    messages: List[ChatMessage]
    output_tokens: int = Field(default=8192)
    stream: Literal[True]
    stream_options: StreamOptions | None = None
    request_id: str
    prompt_tokens: int

class ChatCompletionContent(BaseModel):
    role: str | None = None
    content: str | None = None

class ChatCompletionChoice(BaseModel):
    index: int
    delta: ChatCompletionContent
    finish_reason: str | None = None

    @field_serializer("delta")
    def serialize_delta(self, delta: ChatCompletionContent) -> dict[str, str]:
        return delta.model_dump(exclude_none=True)

class ChatCompletionUsage(BaseModel):
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int

class ChatCompletionResponse(BaseModel):
    id: str
    object: str = "chat.completion.chunk"
    created: int
    model: str
    choices: List[ChatCompletionChoice]
    usage: ChatCompletionUsage | None = None


def _generate_usage(return_usage: bool, prompt_tokens:int, completion_tokens:int):
    if return_usage:
        return ChatCompletionUsage(
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            total_tokens=prompt_tokens + completion_tokens
        )
    return None


async def generate(body: ChatCompletionRequest, stream_options:StreamOptions):
    created = int(time.time())
    base_response = {
        "id":body.request_id,
        "object": "chat.completion.chunk",
        "created":created,
        "model":"mock",
    }
    await asyncio.sleep(ttft)
    delta = ChatCompletionContent(role="assistant")
    payload = ChatCompletionResponse(
        **base_response,
        choices=[ChatCompletionChoice(index=0, delta=delta)],
        usage=_generate_usage(stream_options.continuous_usage_stats, body.prompt_tokens, 0)
    )
    yield f"data: {payload.model_dump_json()}\n\n"
    for i in range(body.output_tokens):
        delta = ChatCompletionContent(content="bcd ")
        payload = ChatCompletionResponse(
            **base_response,
            choices=[ChatCompletionChoice(index=0, delta=delta)],
            usage=_generate_usage(stream_options.continuous_usage_stats, body.prompt_tokens, i + 1)
        )
        yield f"data: {payload.model_dump_json()}\n\n"
        if i < body.output_tokens - 1:
            await asyncio.sleep(tpot)

    payload = ChatCompletionResponse(
        **base_response,
        choices=[
            ChatCompletionChoice(
                index=0,
                delta=ChatCompletionContent(),
                finish_reason="length"
            )
        ],
        usage=_generate_usage(stream_options.continuous_usage_stats, body.prompt_tokens, body.output_tokens)
    )
    yield f"data: {payload.model_dump_json()}\n\n"

    if stream_options.include_usage:
        payload = ChatCompletionResponse(
                **base_response,
                choices=[],
                usage=_generate_usage(stream_options.include_usage, body.prompt_tokens, body.output_tokens)
            )
        yield f"data: {payload.model_dump_json()}\n\n"

    yield "data: [DONE]\n\n"


@app.post("/v1/chat/completions")
async def chat_completions(body: ChatCompletionRequest):
    return StreamingResponse(
        generate(body, body.stream_options or StreamOptions()),
        media_type="text/event-stream"
    )
