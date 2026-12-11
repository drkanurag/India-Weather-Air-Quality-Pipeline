from threading import RLock
import time


class TTLCache:
    """Thread-safe in-memory TTL cache for read-heavy analytics queries."""

    def __init__(self, ttl_seconds=30):
        self.ttl_seconds = max(0, int(ttl_seconds))
        self._store = {}
        self._lock = RLock()

    def get(self, key):
        if self.ttl_seconds <= 0:
            return None
        now = time.monotonic()
        with self._lock:
            entry = self._store.get(key)
            if not entry:
                return None
            expires_at, value = entry
            if now >= expires_at:
                del self._store[key]
                return None
            return value

    def set(self, key, value):
        if self.ttl_seconds <= 0:
            return
        with self._lock:
            self._store[key] = (time.monotonic() + self.ttl_seconds, value)

    def clear(self):
        with self._lock:
            self._store.clear()
