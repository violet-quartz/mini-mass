from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field, field_serializer


class ChatMessage(BaseModel):
    role: Literal["system", "user", "assistant"]
    content: str


class StreamOptions(BaseModel):
    include_usage: bool = False
    continuous_usage_stats: bool = False


class ChatCompletionRequest(BaseModel):
    model: str
    messages: list[ChatMessage]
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
    choices: list[ChatCompletionChoice]
    usage: ChatCompletionUsage | None = None


class ChatCompletionError(BaseModel):
    message: str
    type: str
    param: dict | None = None
    code: str


class ChatCompletionErrorResponse(BaseModel):
    error: ChatCompletionError
