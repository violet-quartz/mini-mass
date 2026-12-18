import asyncio
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal, List, Annotated

from fastapi import FastAPI, Header, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field, field_serializer

@asynccontextmanager
async def lifespan(app: FastAPI):
    from transformers import AutoTokenizer

    default_tokenizer = Path(__file__).resolve().parents[1] / "tokenizers" / "Qwen3-8B"
    tokenizer_name = os.getenv("MOCK_TOKENIZER", str(default_tokenizer))
    app.state.tokenizer = await asyncio.to_thread(
        AutoTokenizer.from_pretrained, tokenizer_name
    )
    yield


app = FastAPI(lifespan=lifespan)

ttft = float(os.getenv("MOCK_TTFT_SECONDS", "1.0"))
tpot = float(os.getenv("MOCK_TPOT_SECONDS", "0.02"))

class ChatMessage(BaseModel):
    role: Literal["system", "user", "assistant"]
    content: str

class StreamOptions(BaseModel):
    include_usage: bool = False
    continuous_usage_stats: bool = False


class ChatCompletionRequest(BaseModel):
    model: str
    messages: List[ChatMessage]
    max_tokens: int = Field(default=1024)
    stream: Literal[True]
    stream_options: StreamOptions | None = None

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


def _generate_usage(stream_options:StreamOptions, prompt_tokens:int, completion_tokens:int, usage_type:str):
    if stream_options:
        if ((stream_options.include_usage and usage_type == "final_usage")
            or (stream_options.include_usage and stream_options.continuous_usage_stats and usage_type == "continuous_usage")):
            return ChatCompletionUsage(
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                total_tokens=prompt_tokens + completion_tokens
            )
    return None


def count_prompt_tokens(tokenizer, messages: List[ChatMessage]) -> int:
    token_ids = tokenizer.apply_chat_template(
        [message.model_dump() for message in messages],
        tokenize=True,
        add_generation_prompt=True,
        return_dict=False,
    )
    return len(token_ids)


async def generate(body: ChatCompletionRequest, stream_options: StreamOptions, request_id: str, tokenizer):
    loop = asyncio.get_running_loop()
    created = loop.time() + ttft
    base_response = {
        "id":request_id,
        "object": "chat.completion.chunk",
        "model":body.model,
        "created": int(time.time() + ttft)
    }
    prompt_tokens = count_prompt_tokens(tokenizer, body.messages)
    delta = ChatCompletionContent(role="assistant")
    payload = ChatCompletionResponse(
        **base_response,
        choices=[ChatCompletionChoice(index=0, delta=delta)],
        usage=_generate_usage(stream_options, prompt_tokens, 0, "continuous_usage")
    )
    payload2 = ChatCompletionResponse(
        **base_response,
        choices=[ChatCompletionChoice(index=0, delta=ChatCompletionContent(content="bcd "))],
        usage=_generate_usage(stream_options, prompt_tokens, 1, "continuous_usage")
    )
    now = loop.time()
    asyncio.sleep(created-now)
    yield f"data: {payload.model_dump_json()}\n\n"
    yield f"data: {payload2.model_dump_json()}\n\n"

    for i in range(1, body.max_tokens):
        next_tick = loop.time() + tpot
        delta = ChatCompletionContent(content="bcd ")
        payload = ChatCompletionResponse(
            **base_response,
            choices=[ChatCompletionChoice(index=0, delta=delta)],
            usage=_generate_usage(stream_options, prompt_tokens, i + 1, "continuous_usage")
        )
        now = loop.time()
        await asyncio.sleep(next_tick - now)
        yield f"data: {payload.model_dump_json()}\n\n"

    payload = ChatCompletionResponse(
        **base_response,
        choices=[
            ChatCompletionChoice(
                index=0,
                delta=ChatCompletionContent(),
                finish_reason="length"
            )
        ],
        usage=_generate_usage(stream_options, prompt_tokens, body.max_tokens, "continuous_usage")
    )
    yield f"data: {payload.model_dump_json()}\n\n"

    if stream_options and stream_options.include_usage:
        payload = ChatCompletionResponse(
                **base_response,
                choices=[],
                usage=_generate_usage(stream_options, prompt_tokens, body.max_tokens, "final_usage")
            )
        yield f"data: {payload.model_dump_json()}\n\n"

    yield "data: [DONE]\n\n"


@app.post("/v1/chat/completions")
async def chat_completions(
    request: Request,
    body: ChatCompletionRequest,
    x_request_id: Annotated[str, Header()]):
    return StreamingResponse(
        generate(body, body.stream_options, x_request_id, request.app.state.tokenizer),
        media_type="text/event-stream"
    )
