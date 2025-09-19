import time
import threading
from collections import defaultdict, deque
from typing import Tuple

class SlidingWindowRateLimiter:
    """
    Sliding Window Rate Limiter.
    Allows up to `max_requests` in last `window_seconds` per client.
    Thread-safe.
    """

    def __init__(self, max_requests: int, window_seconds: float):
        if max_requests <= 0:
            raise ValueError("max_requests must be positive")
        if window_seconds <= 0:
            raise ValueError("window_seconds must be positive")

        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self.requests = defaultdict(deque)  # client_id -> deque of timestamps
        self.lock = threading.Lock()

    def is_allowed(self, client_id: str) -> Tuple[bool, float]:
        """
        Check if a request from `client_id` is allowed.

        Returns:
            Tuple[bool, float]: (allowed, retry_after_seconds)
            retry_after_seconds is 0 if allowed, else seconds to wait.
        """
        now = time.monotonic()  # avoids system clock issues
        window_start = now - self.window_seconds

        with self.lock:
            # Get or create deque for client
            client_requests = self.requests[client_id]

            # Prune old requests outside the current window
            while client_requests and client_requests[0] <= window_start:
                client_requests.popleft()

            # Check if adding this request would exceed limit
            if len(client_requests) < self.max_requests:
                client_requests.append(now)
                return True, 0.0
            else:
                # Calculate how long until the oldest request in window expires
                oldest_in_window = client_requests[0]
                retry_after = oldest_in_window + self.window_seconds - now
                # Safety: ensure non-negative
                retry_after = max(0.0, retry_after)
                return False, retry_after

    def cleanup(self, max_age_seconds: float = 3600.0):
        """
        Optional: Clean up clients that haven't made requests in a while.
        Prevents memory leaks from abandoned clients.
        """
        now = time.monotonic()
        with self.lock:
            stale_clients = [
                client_id for client_id, timestamps in self.requests.items()
                if not timestamps or (now - timestamps[-1]) > max_age_seconds
            ]
            for client_id in stale_clients:
                del self.requests[client_id]


# ======== EXAMPLE USAGE & TESTS ========

if __name__ == "__main__":
    # Allow 3 requests per 5 seconds
    limiter = SlidingWindowRateLimiter(max_requests=3, window_seconds=5.0)

    client = "user123"

    print("Testing rate limiter (3 requests / 5s) for client:", client)
    for i in range(5):
        allowed, retry_after = limiter.is_allowed(client)
        status = "✅ ALLOWED" if allowed else f"❌ DENIED (retry after {retry_after:.2f}s)"
        print(f"Request {i+1}: {status}")
        if i < 4:  # Don't sleep after last request
            time.sleep(1)

    print("\nWaiting 3 seconds to allow window to slide...")
    time.sleep(3)

    allowed, retry_after = limiter.is_allowed(client)
    status = "✅ ALLOWED" if allowed else f"❌ DENIED (retry after {retry_after:.2f}s)"
    print(f"Request 6 (after 3s wait): {status}")

    # Cleanup example
    limiter.cleanup(max_age_seconds=10)