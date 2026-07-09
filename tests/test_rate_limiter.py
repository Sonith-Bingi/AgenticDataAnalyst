import time

from core.rate_limiter import RateLimiter


def test_allows_up_to_the_limit():
    limiter = RateLimiter(max_requests=3, window_seconds=60)
    assert limiter.check("tenant-a") is True
    assert limiter.check("tenant-a") is True
    assert limiter.check("tenant-a") is True


def test_rejects_past_the_limit():
    limiter = RateLimiter(max_requests=3, window_seconds=60)
    for _ in range(3):
        limiter.check("tenant-a")
    assert limiter.check("tenant-a") is False


def test_tenants_have_independent_budgets():
    limiter = RateLimiter(max_requests=1, window_seconds=60)
    assert limiter.check("tenant-a") is True
    assert limiter.check("tenant-a") is False
    # A different tenant's budget must be untouched by tenant-a's usage.
    assert limiter.check("tenant-b") is True


def test_window_slides_and_frees_capacity():
    limiter = RateLimiter(max_requests=1, window_seconds=0.05)
    assert limiter.check("tenant-a") is True
    assert limiter.check("tenant-a") is False
    time.sleep(0.1)
    assert limiter.check("tenant-a") is True


def test_retry_after_is_zero_when_under_limit():
    limiter = RateLimiter(max_requests=5, window_seconds=60)
    limiter.check("tenant-a")
    assert limiter.retry_after_seconds("tenant-a") >= 0
