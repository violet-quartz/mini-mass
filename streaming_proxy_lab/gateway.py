import asyncio

from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
import httpx
from contextlib import asynccontextmanager, suppress

from anyio import CancelScope

@asynccontextmanager
async def lifespan(app):
    client = httpx.AsyncClient()
    app.state.http_client = client

    try:
        yield
    finally:
        await client.aclose()

app = FastAPI(lifespan=lifespan)

upstream_url = "http://127.0.0.1:8000/stream"

async def get_from_upstream(request: Request):
    client = request.app.state.http_client
    async with client.stream("GET", upstream_url) as response:
        async for chunk in response.aiter_raw():
            yield chunk

@app.get("/proxy/pull")
async def pull_proxy(request: Request):
    return StreamingResponse(
        get_from_upstream(request),
        media_type="text/event-stream"
    )


async def reader(request: Request, queue: asyncio.Queue, end_obj: object):
    client = request.app.state.http_client
    try:
        async with client.stream("GET", upstream_url) as response:
            chunks = response.aiter_raw()
            try:
                async for chunk in chunks:
                    await queue.put(chunk)
            finally:
                await chunks.aclose()
    except Exception as exc:
        await queue.put(exc)
    else:
        await queue.put(end_obj)


async def get_from_queue(request: Request, queue: asyncio.Queue):
    end_obj = object()
    reader_task = asyncio.create_task(reader(request, queue, end_obj))
    try:
        while True:
            item = await queue.get()
            if item is end_obj:
                break
            if isinstance(item, Exception):
                raise item
            yield item
    finally:
        reader_task.cancel()
        with CancelScope(shield=True), suppress(asyncio.CancelledError):
            await reader_task


class QueueStreamingResponse(StreamingResponse):
    async def stream_response(self, send):
        try:
            await super().stream_response(send)
        finally:
            # A downstream send can fail while the iterator is suspended at yield.
            with CancelScope(shield=True):
                await self.body_iterator.aclose()


@app.get("/proxy/queue")
async def push_proxy(request: Request):
    queue = asyncio.Queue(maxsize=5)
    return QueueStreamingResponse(
        get_from_queue(request, queue),
        media_type="text/event-stream"
    )
