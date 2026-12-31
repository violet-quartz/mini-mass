import asyncio
import logging
import os
import signal
import time
from contextlib import asynccontextmanager, suppress
from enum import StrEnum
from typing import Annotated, List

from anyio import CancelScope
from fastapi import FastAPI, Header, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry, 
    Counter, 
    Gauge, 
    generate_latest,
    disable_created_metrics
)

from chat_protocol import (
    ChatCompletionChoice,
    ChatCompletionContent,
    ChatCompletionError,
    ChatCompletionErrorResponse,
    ChatCompletionRequest,
    ChatCompletionResponse,
    ChatCompletionUsage,
    StreamOptions,
)
from runtime_monitor import runtime_monitor
from streaming_response import QueueStreamingResponse
from tokenizer_utils import count_prompt_tokens, load_tokenizer

startup_seconds = float(os.getenv("ENGINE_START_SECONDS", 0))


class EngineStatus(StrEnum):
    STARTING = "starting"
    HEALTHY = "healthy"
    UNHEALTHY = "unhealthy"


async def initialize_engine(app: FastAPI):
    try:
        await asyncio.sleep(startup_seconds)
    except Exception:
        app.state.status = EngineStatus.UNHEALTHY
        logging.getLogger(__name__).exception("Engine initialization failed")
        # Lifespan startup has already completed. Ask Uvicorn to shut down.
        signal.raise_signal(signal.SIGTERM)
        return
    app.state.status = EngineStatus.HEALTHY


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.status = EngineStatus.STARTING
    app.state.tokenizer = await load_tokenizer()
    init_task = asyncio.create_task(initialize_engine(app))

    try:
        async with runtime_monitor("engine"):
            yield
    finally:
        if not init_task.done():
            init_task.cancel()
        with suppress(asyncio.CancelledError):
            await init_task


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
        prompt_tokens = await asyncio.to_thread(
            count_prompt_tokens, tokenizer, [message.model_dump() for message in body.messages]
        )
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
        request_success.labels(body.model, ENGINE, "length").inc()
    except asyncio.CancelledError:
        request_success.labels(body.model, ENGINE, "abort").inc()
        print(f"Request_id={request_id}, Engine generation cancelled.")
        raise
    except Exception as ex:
        output_collector.put(ex)
        request_success.labels(body.model, ENGINE, "error").inc()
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
    engine_task = asyncio.create_task(engine_generate_output(body, request_id, output_collector, tokenizer, mock_fault))
    try:
        completion_tokens = 0
        while True:
            output = await output_collector.get()
            if isinstance(output, Exception):
                if str(output) == "ENGINE_CRASH":
                    raise output
                error_response = generate_error_response(output)
                yield f"data: {error_response.model_dump_json()}\n\n"
                yield "data: [DONE]\n\n"
                break
            delta_tokens, responses = await convert_to_responses(output, stream_options, body.model, tokenizer, completion_tokens)
            completion_tokens += delta_tokens
            for r in responses:
                yield f"data: {r.model_dump_json()}\n\n"
            if output.finished:
                yield "data: [DONE]\n\n"
                break
    finally:
        if not engine_task.done() and engine_abort_after_disconnect:
            engine_task.cancel()
        with CancelScope(shield=True), suppress(asyncio.CancelledError):
            await engine_task


@app.post("/v1/chat/completions")
async def chat_completions(
    request: Request,
    body: ChatCompletionRequest,
    x_request_id: Annotated[str, Header()],
    x_mock_fault: Annotated[str | None, Header()] = None):
    status = request.app.state.status
    if status != EngineStatus.HEALTHY:
        return JSONResponse(
            status_code=503,
            content={"error": {
                "message": f"Engine is {status}",
                "type": "server_error",
                "code": "engine_not_ready",
            }},
        )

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


@app.get(
    "/health",
    response_class=Response,
    responses={503: {"description": "Engine is starting or unhealthy"}},
)
async def health(request: Request):
    if request.app.state.status == EngineStatus.HEALTHY:
        return Response(status_code=200)

    return Response(status_code=503)
