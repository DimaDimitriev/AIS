from collections import defaultdict
import os
import time


class FixedWindowRateLimiter:
    """In-memory fixed-window rate limiter returning X-RateLimit-* headers."""

    def __init__(self, global_limit: int = 100, login_limit: int = 5, window_seconds: int = 900):
        self.global_limit = global_limit
        self.login_limit = login_limit
        self.window_seconds = window_seconds
        self._buckets: dict[tuple[str, str], tuple[int, int]] = defaultdict(lambda: (0, 0))

    def check(self, client_ip: str, bucket_name: str) -> tuple[bool, dict[str, str]]:
        limit = self.login_limit if bucket_name == "login" else self.global_limit
        now = int(time.time())
        window_id = now // self.window_seconds
        reset_ts = (window_id + 1) * self.window_seconds

        key = (client_ip, bucket_name)
        stored_window, count = self._buckets[key]
        if stored_window != window_id:
            count = 0

        if count >= limit:
            headers = {
                "X-RateLimit-Limit": str(limit),
                "X-RateLimit-Remaining": "0",
                "X-RateLimit-Reset": str(reset_ts),
                "Retry-After": str(max(1, reset_ts - now)),
            }
            return False, headers

        count += 1
        self._buckets[key] = (window_id, count)
        remaining = max(0, limit - count)
        headers = {
            "X-RateLimit-Limit": str(limit),
            "X-RateLimit-Remaining": str(remaining),
            "X-RateLimit-Reset": str(reset_ts),
        }
        return True, headers


def build_rate_limiter_from_env() -> FixedWindowRateLimiter:
    return FixedWindowRateLimiter(
        global_limit=int(os.environ.get("RATE_LIMIT_GLOBAL", "100")),
        login_limit=int(os.environ.get("RATE_LIMIT_LOGIN", "5")),
        window_seconds=int(os.environ.get("RATE_LIMIT_WINDOW_SECONDS", "900")),
    )
