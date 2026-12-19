import json
import logging
import unittest
from uuid import UUID

from cache import TTLCache
from observability import log_event, request_id


class CacheTests(unittest.TestCase):
    def test_lru(self):
        cache = TTLCache(max_size=2)
        cache.set("a", 1)
        cache.set("b", 2)
        self.assertEqual(cache.get("a"), 1)
        cache.set("c", 3)
        self.assertIsNone(cache.get("b"))
        self.assertEqual(cache.stats()["evictions"], 1)
        for bad in (False, 0, 1.5):
            with self.assertRaises(ValueError):
                TTLCache(max_size=bad)

    def test_expiration_before_eviction(self):
        now = 0
        cache = TTLCache(clock=lambda: now, max_size=2)
        cache.set("a", 1)
        cache.set("b", 2, ttl=1)
        now = 1
        cache.set("c", 3)
        self.assertEqual(cache.get("a"), 1)
        self.assertIsNone(cache.get("b"))
        cache.delete("a")
        cache.invalidate_prefix("c")
        stats = cache.stats()
        self.assertEqual(
            stats, dict(hits=1, misses=1, expirations=1, evictions=0, invalidations=2, size=0)
        )
        with self.assertRaises(TypeError):
            stats["size"] = 1
        cache.reset_stats()
        self.assertEqual(stats["hits"], 1)
        self.assertEqual(cache.stats()["hits"], 0)

    def test_logging(self):
        logger = logging.getLogger("cache")
        rid = request_id({"X-Request-ID": "abc"})
        self.assertEqual(UUID(request_id({})).version, 4)
        with self.assertLogs(logger) as logs:
            log_event(
                logger,
                logging.INFO,
                "lookup",
                rid,
                rows=[{"access_token": "hidden"}],
                password="hidden",
                clientSecret="hidden",
            )
        line = logs.records[0].getMessage()
        self.assertNotIn("hidden", line)
        self.assertEqual(json.loads(line)["correlation_id"], "abc")
