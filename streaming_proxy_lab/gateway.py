import asyncio
from urllib.request import Request

from fastapi import FastAPI
from fastapi.responses import StreamingResponse
import httpx
from contextlib import asynccontextmanager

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
    
    request = client.build_request(
        "GET",
        upstream_url
    )
    
    response = await client.send(request, stream=True)

    async for chunk in response.aiter_raw():
        yield chunk

    response.aclose()

@app.get("/proxy/pull")
async def pull_proxy(request: Request):
    return StreamingResponse(
        get_from_upstream(request),
        media_type="text/event-stream"
    )


async def reader(request:Request, queue:asyncio.Queue):
    client = request.app.state.http_client
        
    request = client.build_request(
        "GET",
        upstream_url
    )
    
    response = await client.send(request, stream=True)

    async for line in response.aiter_lines():
        if line.startswith("data: "):
            await queue.put(line)

    await queue.put("end")

async def writer(queue:asyncio.Queue):
    while True:
        chunk = await queue.get()
        if chunk.startswith("end"):
            break
        yield chunk.encode()


@app.get("/proxy/queue")
async def push_proxy(request: Request):
    queue = asyncio.Queue(maxsize=5)
    async with asyncio.TaskGroup() as tg:
        tg.create_task(reader(request, queue))
        writer_task = tg.create_task(writer(queue))
        return StreamingResponse(
            writer_task,
            media_type="text/event-stream"
        )

                
            
    
