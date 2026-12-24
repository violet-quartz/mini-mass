from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass


class TokenBucket:
    capacity: float
    refill_rate: float
    tokens: float
    def __init__(self, capacity: float, refill_rate: float, last_refill_time:float):
        self.capacity = capacity
        self.refill_rate = refill_rate
        self.tokens = capacity
        self.last_refill_time = last_refill_time

    def admission(self, request_time: float, token_cnt: float) -> bool:
        elapsed = request_time - self.last_refill_time
        self.tokens = min(self.capacity, self.tokens + self.refill_rate * elapsed)
        self.last_refill_time = request_time
        if token_cnt <= self.tokens:
            return True
        return False

    def settlement(self, settlement_time: float, excess_tokens: int):
        elapsed = settlement_time - self.last_refill_time
        self.tokens = min(self.capacity, self.tokens + self.refill_rate * elapsed)
        self.last_refill_time = settlement_time
        self.tokens = min(self.capacity, self.tokens - excess_tokens)


class TokenBucketRateLimiter:
    def __init__(self, rpm: float, tpm: float, clock: Callable[[], float] = time.monotonic):
        self.clock = clock
        now = self.clock()
        self.rpm_bucket = TokenBucket(capacity=rpm, refill_rate=rpm/60, last_refill_time=now)
        self.tpm_bucket = TokenBucket(capacity=tpm, refill_rate=tpm/60, last_refill_time=now)


    def admission(self, token_cnt: float) -> bool:
        request_time = self.clock()
        a1 = self.rpm_bucket.admission(request_time, 1)
        a2 = self.tpm_bucket.admission(request_time, token_cnt)
        if a1 and a2:
            self.rpm_bucket.tokens -= 1
            self.tpm_bucket.tokens -= token_cnt
            return True
        return False

    def settlement(self, excess_requests: int, excess_tokens: int):
        settlement_time = self.clock()
        if excess_requests != 0:
            self.rpm_bucket.settlement(settlement_time, excess_requests)
        if excess_tokens != 0:
            self.tpm_bucket.settlement(settlement_time, excess_tokens)

class TenantRateLimiter:
    def __init__(self, quotas: dict, clock: Callable[[], float] = time.monotonic):
        self.limiters: dict[str, TokenBucketRateLimiter] = {
            tenant_id: TokenBucketRateLimiter(
                rpm=quota["rpm"],
                tpm=quota["tpm"],
                clock=clock,
            )
            for tenant_id, quota in quotas.items()
        }

    def admission(self, tenant_id: str, token_cnt: int) -> QuotaReservation | None:
        limiter = self.limiters[tenant_id]
        if not limiter.admission(token_cnt):
            return None
        return QuotaReservation(limiter=limiter, estimated_tokens=token_cnt)

    def settlement(self, tenant_id: str, excess_requests: int = 0, excess_tokens: int = 0):
        self.limiters[tenant_id].settlement(excess_requests, excess_tokens)


@dataclass
class QuotaReservation:
    limiter: TokenBucketRateLimiter
    estimated_tokens: int
    upstream_accepted: bool = False
    actual_tokens: int | None = None
    settled: bool = False

    def settlement(self):
        if self.settled:
            return
        if not self.upstream_accepted:
            self.limiter.settlement(
                excess_requests=0,
                excess_tokens=-self.estimated_tokens
            )
        elif self.actual_tokens is not None:
            self.limiter.settlement(
                excess_requests=0,
                excess_tokens=self.actual_tokens - self.estimated_tokens
            )
        self.settled = True
