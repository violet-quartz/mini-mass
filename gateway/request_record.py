from dataclasses import dataclass, field
import time
from typing import Literal

from gateway.rate_limiting import QuotaReservation


def now_ms() -> int:
    return time.time_ns() // 1_000_000


SettlementStatus = Literal["refund", "extra_charge", "unchanged", "reserved"]
RequestStatus = Literal[
    "success", "invalid_request", "auth_failed", "concurrency_limited", "rate_limited",
    "quota_not_configured", "upstream_error", "engine_error",
    "client_disconnect", "cancelled", "ttft_timeout", "inter_token_timeout",
    "total_timeout", "internal_error",
]
UsageStatus = Literal["UNKNOWN", "PARTIAL", "FINAL"]


def error_code(payload: object, fallback: str) -> str:
    error = payload.get("error") if isinstance(payload, dict) else None
    code = error.get("code") if isinstance(error, dict) else None
    return str(code) if code is not None else fallback


def token_count(value: object) -> int | None:
    return value if type(value) is int and value >= 0 else None


def has_output(event: dict) -> bool:
    choices = event.get("choices")
    if isinstance(choices, list):
        for choice in choices:
            delta = choice.get("delta") if isinstance(choice, dict) else None
            if isinstance(delta, dict) and any(
                delta.get(key) for key in ("content", "reasoning_content", "tool_calls")
            ):
                return True
    return False


@dataclass(slots=True)
class RequestRecord:
    request_id: str
    client_request_id: str | None = None
    tenant_id: str | None = None
    model: str | None = None
    http_status: int | None = None
    error_code: str | None = None
    request_status: RequestStatus | None = None
    usage_status: UsageStatus = "UNKNOWN"
    prompt_tokens: int | None = None
    completion_tokens: int | None = None
    reserved_tokens: int | None = None
    settlement_status: SettlementStatus | None = None
    settlement_tokens: int | None = None
    start_at: int = field(default_factory=now_ms)
    first_output_time: int | None = None
    ended_at: int | None = None

    def finish(self, status: RequestStatus, code: str | None = None) -> bool:
        """Record the first terminal result. Return True only for that transition."""
        if self.request_status is not None:
            return False
        self.request_status = status
        self.error_code = None if status == "success" else (code or status)
        return True

    def observe(self, event: dict, reservation: QuotaReservation):
        if "error" in event:
            self.finish("engine_error", error_code(event, "engine_error"))
            return

        choices = event.get("choices")
        if self.first_output_time is None and has_output(event):
            self.first_output_time = now_ms()

        usage = event.get("usage")
        if not isinstance(usage, dict) or self.usage_status == "FINAL":
            return
        self.prompt_tokens = token_count(usage.get("prompt_tokens"))
        self.completion_tokens = token_count(usage.get("completion_tokens"))
        self.usage_status = "FINAL" if choices == [] else "PARTIAL"
        if self.usage_status == "FINAL":
            reservation.actual_tokens = token_count(usage.get("total_tokens"))

    def settle(self, reservation: QuotaReservation):
        reservation.settlement()
        delta = reservation.settlement_tokens
        self.settlement_tokens = delta
        if delta is None:
            self.settlement_status = "reserved"
        elif delta < 0:
            self.settlement_status = "refund"
        elif delta > 0:
            self.settlement_status = "extra_charge"
        else:
            self.settlement_status = "unchanged"
