"""Per-request monotonic timings. No second database write for instrumentation."""

from dataclasses import dataclass, field
from time import monotonic_ns

from gateway import storage
from gateway.rate_limiting import QuotaReservation
from gateway.request_record import RequestRecord


def elapsed_ms(start: int | None, end: int | None) -> float | None:
    if start is None or end is None:
        return None
    return (end - start) / 1_000_000


@dataclass(slots=True)
class RequestTiming:
    received: int = field(default_factory=monotonic_ns)
    upstream_start: int | None = None
    headers_received: int | None = None
    first_output: int | None = None
    forwarded: int | None = None
    settlement_ms: float | None = None
    submitted: int | None = None
    worker_start: int | None = None
    worker_end: int | None = None
    resumed: int | None = None
    insert_ok: bool = False

    def settle(self, record: RequestRecord, reservation: QuotaReservation):
        start = monotonic_ns()
        try:
            record.settle(reservation)
        finally:
            self.settlement_ms = elapsed_ms(start, monotonic_ns())

    def insert(self, record: RequestRecord):
        # Measure the synchronous call on the worker, including commit and close.
        self.worker_start = monotonic_ns()
        try:
            storage.insert_record(record)
            self.insert_ok = True
        finally:
            self.worker_end = monotonic_ns()

    def durations_ms(self) -> dict[str, float | None]:
        return {
            "before_upstream": elapsed_ms(self.received, self.upstream_start),
            "upstream_wait": elapsed_ms(self.upstream_start, self.first_output),
            "to_headers": elapsed_ms(self.upstream_start, self.headers_received),
            "headers_to_output": elapsed_ms(self.headers_received, self.first_output),
            "forward": elapsed_ms(self.first_output, self.forwarded),
            "gateway_ttft": elapsed_ms(self.received, self.forwarded),
            "settlement": self.settlement_ms,
            "worker_wait": elapsed_ms(self.submitted, self.worker_start),
            "sqlite_write": elapsed_ms(self.worker_start, self.worker_end),
            "loop_resume": elapsed_ms(self.worker_end, self.resumed),
            "insert_total": elapsed_ms(self.submitted, self.resumed),
        }
