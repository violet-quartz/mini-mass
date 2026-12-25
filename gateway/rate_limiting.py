from __future__ import annotations

import math
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal


@dataclass
class QuotaRejection:
    quota_type: Literal["rpm", "tpm"]
    limit: int
    remaining: int
    requested: int
    retry_after: int | None  # None means even a full bucket cannot admit this request.
    also_limited_by: Literal["rpm", "tpm"] | None = None


class TokenBucket:
    def __init__(self, capacity: int, refill_rate: float, last_refill_time: float):
        self.capacity = capacity
        self.refill_rate = refill_rate
        self.tokens:float = capacity
        self.last_refill_time = last_refill_time

    def refill(self, now: float):
        elapsed = now - self.last_refill_time
        self.tokens = min(self.capacity, self.tokens + self.refill_rate * elapsed)
        self.last_refill_time = now

    def admission(self, now: float, requested: int, quota_type: Literal["rpm", "tpm"]) -> QuotaRejection | None:
        self.refill(now)
        if requested <= self.tokens:
            return None
        retry_after = None
        if requested <= self.capacity:
            retry_after = math.ceil((requested - self.tokens) / self.refill_rate)
        return QuotaRejection(quota_type, self.capacity, max(0, math.floor(self.tokens)), requested, retry_after)

    def settlement(self, settlement_time: float, excess_tokens: int):
        self.refill(settlement_time)
        self.tokens = min(self.capacity, self.tokens - excess_tokens)


class TokenBucketRateLimiter:
    def __init__(self, rpm: int, tpm: int, clock: Callable[[], float] = time.monotonic):
        self.clock = clock
        now = self.clock()
        self.rpm_bucket = TokenBucket(rpm, rpm / 60, now)
        self.tpm_bucket = TokenBucket(tpm, tpm / 60, now)

    def admission(self, token_cnt: int) -> QuotaRejection | None:
        now = self.clock()
        rpm = self.rpm_bucket.admission(now, 1, "rpm")
        tpm = self.tpm_bucket.admission(now, token_cnt, "tpm")
        if rpm and tpm:
            # Report the binding limit. An impossible request takes priority.
            if tpm.retry_after is None or (
                rpm.retry_after is not None and tpm.retry_after >= rpm.retry_after
            ):
                tpm.also_limited_by = "rpm"
                return tpm
            rpm.also_limited_by = "tpm"
            return rpm
        if rpm or tpm:
            return rpm or tpm
        self.rpm_bucket.tokens -= 1
        self.tpm_bucket.tokens -= token_cnt
        return None

    def settlement(self, excess_requests: int, excess_tokens: int):
        settlement_time = self.clock()
        if excess_requests != 0:
            self.rpm_bucket.settlement(settlement_time, excess_requests)
        if excess_tokens != 0:
            self.tpm_bucket.settlement(settlement_time, excess_tokens)


class TenantQuotaNotConfiguredError(Exception):
    """An authenticated tenant has no entry in the quota configuration."""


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

    def admission(self, tenant_id: str, token_cnt: int) -> QuotaReservation | QuotaRejection:
        limiter = self.limiters.get(tenant_id)
        if limiter is None:
            raise TenantQuotaNotConfiguredError(tenant_id)
        rejection = limiter.admission(token_cnt)
        if rejection is not None:
            return rejection
        return QuotaReservation(limiter=limiter, estimated_tokens=token_cnt)


@dataclass
class QuotaReservation:
    limiter: TokenBucketRateLimiter
    estimated_tokens: int
    upstream_accepted: bool = False
    actual_tokens: int | None = None
    settled: bool = False
    settlement_tokens: int | None = None

    def settlement(self):
        if self.settled:
            return
        # Negative refunds quota, positive charges extra. None keeps the reservation.
        if not self.upstream_accepted:
            self.settlement_tokens = -self.estimated_tokens
        elif self.actual_tokens is not None:
            self.settlement_tokens = self.actual_tokens - self.estimated_tokens
        if self.settlement_tokens is not None:
            self.limiter.settlement(excess_requests=0, excess_tokens=self.settlement_tokens)
        self.settled = True
