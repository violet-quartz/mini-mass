import asyncio
import os
import time
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Literal, List, Annotated

from anyio import CancelScope
from fastapi import FastAPI, Header, Request, Response
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field, field_serializer
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry, 
    Counter, 
    Gauge, 
    generate_latest,
    disable_created_metrics
)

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
registry = CollectorRegistry()

ttft = float(os.getenv("MOCK_TTFT_SECONDS", "1.0"))
tpot = float(os.getenv("MOCK_TPOT_SECONDS", "0.02"))
engine_abort_after_disconnect = bool(int(os.getenv("ENGINE_ABORT_AFTER_DISCONNECT", 1)))

MODEL = "Qwen3-8B"
ENGINE = 0
labelnames = ["model_name", "engine"]

disable_created_metrics()

running_requests = Gauge(
    "vllm:num_requests_running",
    "Number of requests in model execution batches.",
    labelnames,
    registry=registry
)

generation_tokens = Counter(
    "vllm:generation_tokens_total",
    "Number of generation tokens processed.",
    labelnames=labelnames,
    registry=registry
)

prompt_tokens_total = Counter(
    "vllm:prompt_tokens_total",
    "Number of prompt tokens.",
    labelnames=labelnames,
    registry=registry
)

request_success = Counter(
    "vllm:request_success",
    "Count of successfully processed requests.",
    labelnames + ["finished_reason"],
    registry=registry
) # finished_reason: length, abort, error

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

class ChatCompletionErrorResponse(BaseModel):
    error: ChatCompletionError

class ChatCompletionError(BaseModel):
    message: str
    type: str
    param: dict = None
    code: str

class RequestOutput(BaseModel):
    request_id:str
    created: int
    prompt_tokens:int
    token_ids: List[int]
    finished: bool
    finish_reason: str | None = None
    first_output: bool = False

    def add(self, next_output: RequestOutput) -> None:
        self.token_ids.extend(next_output.token_ids)
        self.finished |= next_output.finished
        self.finish_reason = next_output.finish_reason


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


class OutputCollector:
    def __init__(self):
        self.output: RequestOutput | Exception | None = None
        self.ready = asyncio.Event()

    def put(self, output:RequestOutput | Exception | None) -> None:
        if self.output is None or isinstance(output, Exception):
            self.output = output
            self.ready.set()
        elif isinstance(self.output, RequestOutput) and isinstance(output, RequestOutput):
            self.output.add(output)

    async def get(self) -> RequestOutput | Exception:
        while (output := self.output) is None:
            await self.ready.wait()
        self.output = None
        self.ready.clear()
        return output


async def engine_generate_output(body: ChatCompletionRequest, request_id: str, output_collector:OutputCollector, tokenizer, mock_fault: str | None = None):
    loop = asyncio.get_running_loop()
    start = loop.time()
    running_requests.labels(body.model, ENGINE).inc()
    output_tokens = 0
    try:
        next_tick = start + ttft
        created = int(time.time() + ttft)
        prompt_tokens = await asyncio.to_thread(count_prompt_tokens, tokenizer, body.messages)
        prompt_tokens_total.labels(body.model, ENGINE).inc(prompt_tokens)
        output = RequestOutput(
            request_id=request_id,
            created=created,
            prompt_tokens=prompt_tokens,
            token_ids=[108386],
            finished=(body.max_tokens==1),
            finish_reason="length" if body.max_tokens== 1 else None,
            first_output=True
        )
        await asyncio.sleep(next_tick - loop.time())
        output_collector.put(output)
        output_tokens += 1
        generation_tokens.labels(body.model, ENGINE).inc()

        if mock_fault:
            await asyncio.sleep(0.02)
            raise Exception(mock_fault)

        for i in range(1, body.max_tokens):
            next_tick = start + ttft + tpot * i
            output = RequestOutput(
                    request_id=request_id,
                    created=created,
                    prompt_tokens=prompt_tokens,
                    token_ids=[108386],
                    finished=(body.max_tokens==(i + 1)),
                    finish_reason="length" if body.max_tokens==(i + 1) else None
                )
            await asyncio.sleep(next_tick - loop.time())
            output_collector.put(output)
            output_tokens += 1
            generation_tokens.labels(body.model, ENGINE).inc()
        return 
    except Exception as ex:
        message = str(ex)
        if message == "ENGINE_CRASH":
            raise ex
        else:
            output_collector.put(ex)
            print(f"Request_id={request_id}, Exception happened in engine: {ex}")
    finally:
        running_requests.labels(body.model, ENGINE).dec()
        print(f"Request_id={request_id}, Engine quit generating after {loop.time() - start} seconds with {output_tokens} tokens generated.")

async def convert_to_responses(output: RequestOutput, stream_options: StreamOptions, model: str, tokenizer, completion_tokens:int):
    results = []
    base_response = {
        "id": output.request_id,
        "object": "chat.completion.chunk",
        "model":model,
        "created": output.created,
    }
    if output.first_output:
        resp1 = ChatCompletionResponse(
            **base_response,
            choices=[ChatCompletionChoice(
                index=0,
                delta=ChatCompletionContent(role="assistant")
            )],
            usage=_generate_usage(stream_options, output.prompt_tokens, 0, "continuous_usage")
        )
        results.append(resp1)
    completion_tokens += len(output.token_ids)
    resp = ChatCompletionResponse(
        **base_response,
        choices=[ChatCompletionChoice(
            index=0,
            delta=ChatCompletionContent(content=tokenizer.decode(output.token_ids))
        )],
        usage=_generate_usage(stream_options, output.prompt_tokens, completion_tokens, "continuous_usage")
    )
    results.append(resp)
    if output.finished:
        resp2 = ChatCompletionResponse(
            **base_response,
            choices=[ChatCompletionChoice(
                index=0,
                delta=ChatCompletionContent(),
                finish_reason=output.finish_reason
            )],
            usage=_generate_usage(stream_options, output.prompt_tokens, completion_tokens, "continuous_usage"),
        )
        results.append(resp2)
        if stream_options and stream_options.include_usage:
            resp3 = ChatCompletionResponse(
                    **base_response,
                    choices=[],
                    usage=_generate_usage(stream_options, output.prompt_tokens, completion_tokens, "final_usage")
                )
            results.append(resp3)
    return len(output.token_ids), results

def generate_error_response(output: Exception) -> ChatCompletionErrorResponse:
    return ChatCompletionErrorResponse(
        error=ChatCompletionError(
            message=str(output) or type(output).__name__,
            type="server_error",
            code="engine_error"
        )
    )


async def generate_output(body: ChatCompletionRequest, stream_options: StreamOptions, request_id: str, tokenizer, mock_fault: str | None = None):
    output_collector = OutputCollector()
    request_status = None
    engine_task = asyncio.create_task(engine_generate_output(body, request_id, output_collector, tokenizer, mock_fault))
    try:
        completion_tokens = 0
        while True:
            output = await output_collector.get()
            if isinstance(output, Exception):
                error_response = generate_error_response(output)
                request_status = "error"
                yield f"data: {error_response.model_dump_json()}\n\n"
                yield "data: [DONE]\n\n"
                break
            delta_tokens, responses = await convert_to_responses(output, stream_options, body.model, tokenizer, completion_tokens)
            completion_tokens += delta_tokens
            for r in responses:
                yield f"data: {r.model_dump_json()}\n\n"
            if output.finished:
                request_status = output.finish_reason
                yield "data: [DONE]\n\n"
                break
    finally:
        if request_status is None:
            if engine_abort_after_disconnect:
                request_success.labels(body.model, ENGINE, "abort").inc()
                engine_task.cancel()  
        else:
            request_success.labels(body.model, ENGINE, request_status).inc()
            engine_task.cancel()
        with CancelScope(shield=True), suppress(asyncio.CancelledError):
            await engine_task
            if request_status is None and not engine_abort_after_disconnect:
                request_success.labels(body.model, ENGINE, "length").inc()

class QueueStreamingResponse(StreamingResponse):
    async def stream_response(self, send):
        try:
            await super().stream_response(send)
        finally:
            # A downstream send can fail while the iterator is suspended at yield.
            with CancelScope(shield=True):
                await self.body_iterator.aclose()


@app.post("/v1/chat/completions")
async def chat_completions(
    request: Request,
    body: ChatCompletionRequest,
    x_request_id: Annotated[str, Header()],
    x_mock_fault: Annotated[str | None, Header()] = None):
    return QueueStreamingResponse(
        generate_output(body, body.stream_options, x_request_id, request.app.state.tokenizer, x_mock_fault),
        media_type="text/event-stream"
    )

@app.get("/metrics")
async def metrics():
    return Response(
        content=generate_latest(registry),
        headers={"Content-Type": CONTENT_TYPE_LATEST}
    )
