
import time


class TokenBucket:
    capacity: float
    refill_rate: float
    tokens: int = 0
    def __init__(self, capacity: float, refill_rate: float):
        self.capacity = capacity
        self.refill_rate = refill_rate
        self.tokens = capacity

    def admission(self, request_time: float, token_cnt: float, last_refill_time:float) -> tuple[bool, float]:
        elapsed = request_time - last_refill_time
        tokens = min(self.capacity, self.tokens + self.refill_rate * elapsed)
        if token_cnt <= tokens:
            return True, tokens
        return False, tokens

    def settlement(self, excess_tokens: int):
        self.tokens = min(self.capacity, self.tokens - excess_tokens)

        
class TokenBucketRateLimiter:
    def __init__(self, rpm: float, tpm: float):
        self.rpm_bucket = TokenBucket(capacity=rpm, refill_rate=rpm/60)
        self.tpm_bucket = TokenBucket(capacity=tpm, refill_rate=tpm/60)
        self.last_refill_time = time.monotonic() # seconds
        
    def admission(self, request_time: float, token_cnt: float) -> bool:
        a1, t1 = self.rpm_bucket.admission(request_time, 1, self.last_refill_time)
        a2, t2 = self.tpm_bucket.admission(request_time, token_cnt, self.last_refill_time)
        if a1 and a2:
            self.rpm_bucket.tokens = t1 - 1
            self.tpm_bucket.tokens = t2 - token_cnt
            self.last_refill_time = request_time
            return True
        return False

    def settlement(self, excess_requests:int, excess_tokens: int): 
        if excess_requests != 0:
            self.rpm_bucket.settlement(excess_requests)
        if excess_tokens != 0:
            self.tpm_bucket.settlement(excess_tokens)

class TenantRateLimiter:
    def __init__(self, quotas: dict):
        self.limiters: dict[str, TokenBucketRateLimiter] = {
            tenant_id: TokenBucketRateLimiter(
                rpm=quota["rpm"],
                tpm=quota["tpm"],
            )
            for tenant_id, quota in quotas.items()
        }

    def admission(self, tenant_id: str, token_cnt: int) -> bool:
        limiter = self.limiters[tenant_id]
        return limiter.admission(
            request_time=time.monotonic(),
            token_cnt=token_cnt
        )

    def settlement(self, tenant_id: str, excess_requests:int=0, excess_tokens:int=0):
        limiter = self.limiters[tenant_id]
        return limiter.settlement(excess_requests, excess_tokens)