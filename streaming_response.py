from anyio import CancelScope
from fastapi.responses import StreamingResponse


class QueueStreamingResponse(StreamingResponse):
    async def stream_response(self, send):
        try:
            await super().stream_response(send)
        finally:
            # A downstream send can fail while the iterator is suspended at yield.
            aclose = getattr(self.body_iterator, "aclose", None)
            if aclose is not None:
                with CancelScope(shield=True):
                    await aclose()
