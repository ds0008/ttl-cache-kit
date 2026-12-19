"""Thread-safe in-memory TTL cache with invalidation support."""

from __future__ import annotations

from collections import OrderedDict
from types import MappingProxyType
import threading
import time
from typing import Any, Callable


class TTLCache:
    """Small key-value cache supporting per-entry TTL and explicit invalidation."""

    def __init__(
        self,
        default_ttl: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
        *,
        max_size: int | None = None,
    ) -> None:
        if max_size is not None and (type(max_size) is not int or max_size < 1):
            raise ValueError("max_size must be a positive integer")
        self._max_size = max_size
        if default_ttl <= 0:
            raise ValueError("default_ttl must be positive")
        self._default_ttl = default_ttl
        self._clock = clock
        self._entries: OrderedDict[str, tuple[Any, float]] = OrderedDict()
        self._lock = threading.RLock()
        self.reset_stats()

    def reset_stats(self):
        with self._lock:
            self._counts = dict(hits=0, misses=0, expirations=0, invalidations=0, evictions=0)

    def _purge(self):
        now = self._clock()
        expired = [k for k, (_, deadline) in self._entries.items() if deadline <= now]
        for key in expired:
            del self._entries[key]
        self._counts["expirations"] += len(expired)

    def stats(self):
        with self._lock:
            self._purge()
            return MappingProxyType(dict(self._counts, size=len(self._entries)))

    def set(self, key: str, value: Any, ttl: float | None = None) -> None:
        effective_ttl = self._default_ttl if ttl is None else ttl
        if effective_ttl <= 0:
            self.delete(key)
            return
        expires_at = self._clock() + effective_ttl
        with self._lock:
            if self._max_size is not None and len(self._entries) >= self._max_size:
                self._purge()
                if key not in self._entries and len(self._entries) >= self._max_size:
                    self._entries.popitem(last=False)
                    self._counts["evictions"] += 1
            self._entries[key] = (value, expires_at)
            self._entries.move_to_end(key)

    def get(self, key: str, default: Any = None) -> Any:
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                self._counts["misses"] += 1
                return default
            value, expires_at = entry
            if self._clock() >= expires_at:
                del self._entries[key]
                self._counts["misses"] += 1
                self._counts["expirations"] += 1
                return default
            self._entries.move_to_end(key)
            self._counts["hits"] += 1
            return value

    def delete(self, key: str) -> None:
        with self._lock:
            if self._entries.pop(key, None) is not None:
                self._counts["invalidations"] += 1

    def invalidate_prefix(self, prefix: str) -> int:
        with self._lock:
            keys = [k for k in self._entries if k.startswith(prefix)]
            for key in keys:
                del self._entries[key]
            self._counts["invalidations"] += len(keys)
            return len(keys)

    def get_or_load(self, key: str, loader: Callable[[], Any], ttl: float | None = None) -> Any:
        sentinel = object()
        cached = self.get(key, default=sentinel)
        if cached is not sentinel:
            return cached
        value = loader()
        self.set(key, value, ttl=ttl)
        return value
