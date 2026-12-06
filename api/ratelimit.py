"""Token-bucket rate limit, one bucket per facility.

Each facility has a bucket that holds up to BURST tokens and refills at RATE tokens per second.
Every batch costs one token. No token left -> the API answers 429 + Retry-After.
"""
import time


class TokenBucket:
    def __init__(self, rate: float, burst: int):
        self.rate = rate
        self.burst = burst
        self.buckets = {}            # facility_id -> (tokens left, time of last refill)

    def allow(self, key: str) -> bool:
        now = time.monotonic()
        tokens, last = self.buckets.get(key, (self.burst, now))
        tokens = min(self.burst, tokens + (now - last) * self.rate)   # refill since last time
        if tokens >= 1:
            self.buckets[key] = (tokens - 1, now)
            return True
        self.buckets[key] = (tokens, now)
        return False
