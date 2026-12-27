import json
import math
import os
import time
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Literal

from anyio import move_on_after

StreamTimeoutCode = Literal["ttft_timeout", "inter_token_timeout"]
TimeoutCode = StreamTimeoutCode | Literal["total_timeout"]


def seconds(name: str, default: float) -> float:
    value = float(os.getenv(name, default))
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a finite positive number")
    return value


@dataclass(frozen=True)
class TimeoutConfig:
    """Gateway-wide deadlines in seconds, including request and drain limits."""

    ttft: float
    inter_token: float
    total: float
    drain: float = 1.0

    @classmethod
    def from_env(cls):
        return cls(
            seconds("TTFT_TIMEOUT_SECONDS", 30),
            seconds("INTER_TOKEN_TIMEOUT_SECONDS", 5),
            seconds("TOTAL_TIMEOUT_SECONDS", 300),
            seconds("DRAIN_TIMEOUT_SECONDS", 1),
        )


def timeout_error(code: TimeoutCode) -> dict:
    messages = {
        "ttft_timeout": "Timed out waiting for the first output token.",
        "inter_token_timeout": "Timed out waiting for the next output token.",
        "total_timeout": "Request exceeded the total time limit.",
    }
    return {"error": {"type": "server_error", "code": code, "param": None, "message": messages[code]}}


def timeout_event(code: TimeoutCode) -> bytes:
    return f"data: {json.dumps(timeout_error(code))}\n\n".encode()


class StreamTimeoutError(TimeoutError):
    def __init__(self, code: StreamTimeoutCode):
        super().__init__(code)
        self.code = code


class StreamTimeout:
    def __init__(
        self, *, ttft: float, inter_token: float, clock: Callable[[], float] = time.monotonic
    ):
        self.inter_token = inter_token
        self.clock = clock
        self.code: StreamTimeoutCode = "ttft_timeout"
        self.deadline = clock() + ttft

    def on_output(self):
        self.code = "inter_token_timeout"
        self.deadline = self.clock() + self.inter_token

    @contextmanager
    def reading(self):
        # A single deadline spans headers, heartbeats and incomplete SSE events.
        remaining = self.deadline - self.clock()
        if remaining <= 0:
            raise StreamTimeoutError(self.code)
        with move_on_after(remaining) as scope:
            yield
        if scope.cancel_called:
            raise StreamTimeoutError(self.code)

    @contextmanager
    def forwarding(self):
        start = self.clock()
        try:
            yield
        finally:
            self.deadline += self.clock() - start
