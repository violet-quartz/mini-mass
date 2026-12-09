import asyncio
import time
import json

from fastapi import FastAPI
from fastapi.responses import StreamingResponse

app = FastAPI()

async def generate():
    for i in range(100):
        await asyncio.sleep(0.02)
        payload = {"index": i, "timestamp_ns": time.monotonic_ns()}
        data = f"data: {json.dumps(payload)}\n\n"
        yield data.encode("utf-8") # or data


@app.get("/stream")
async def stream():
    return StreamingResponse(
        generate(),
        media_type="text/event-stream"
    )