# ds-project-3

DS Project 3 - Public repository with tracked engineering issues.

## Caching Layer

`cache.py` provides a thread-safe `TTLCache` with per-entry expiration, prefix invalidation, and `get_or_load`.

Concurrent `get_or_load` misses for one key share the first caller's loader,
TTL and result. A failed load raises the same error for waiting callers and
can be retried. Different keys can load concurrently. Avoid circular loader
dependencies. A loader that requests its own missing key raises `RuntimeError`.

A loader returning `None` is retried on the next miss by default. To avoid
repeated lookups for missing records, use
`cache.get_or_load("user:42", lookup, ttl=60, negative_ttl=5)`.
This stores `None` for five seconds and other results (including zero and
`False`) for sixty. A zero or negative `negative_ttl` disables storing new
negative results. Existing entries keep their original expiry. Concurrent
callers share the first caller's result even when it isn't stored.

## Refresh an entry

`cache.touch("user:42", ttl=30)` returns `True` and sets a live entry's
deadline to 30 seconds from now. The value (including cached `None`), LRU
position and hit/miss counts stay unchanged. Missing or expired keys return
`False`. An expired entry is removed and counted once. A nonpositive or
nonfinite TTL raises `ValueError` without changing the entry.

## Batch operations

```python
cache.set_many({"a": 0, "b": None}, ttl=30)
cache.get_many(["b", "missing", "a"])  # {"b": None, "a": 0}
```

Each nonempty batch takes the lock once and uses one time snapshot. Reads
count each distinct key once in first-seen order and omit misses. Writes
follow mapping order, so later entries can evict earlier ones at capacity.
Omit `ttl` for the cache default. A nonpositive TTL deletes the supplied keys.

## Run Tests

```bash
python -m unittest -v
```
