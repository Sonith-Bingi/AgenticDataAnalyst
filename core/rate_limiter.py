import threading
import time
from collections import defaultdict, deque


class RateLimiter:
    """
    Simple in-process sliding-window rate limiter, keyed by an arbitrary
    string (tenant_id here). Good enough for a single-process deployment;
    would need a shared store (e.g. Redis) if this app ever runs multiple
    API instances behind a load balancer.
    """

    def __init__(self, max_requests: int, window_seconds: float):
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self._hits: dict = defaultdict(deque)
        self._lock = threading.Lock()

    def check(self, key: str) -> bool:
        """
        Records a hit for `key` and returns True if it's within the limit,
        False if this call should be rejected (caller decides how, e.g.
        raising HTTPException(429)).
        """
        now = time.monotonic()
        cutoff = now - self.window_seconds
        with self._lock:
            hits = self._hits[key]
            while hits and hits[0] < cutoff:
                hits.popleft()
            if len(hits) >= self.max_requests:
                return False
            hits.append(now)
            return True

    def retry_after_seconds(self, key: str) -> float:
        """How long until `key` has a free slot again, for a Retry-After header."""
        with self._lock:
            hits = self._hits[key]
            if not hits:
                return 0.0
            return max(0.0, self.window_seconds - (time.monotonic() - hits[0]))
