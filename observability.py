"""Pass request IDs explicitly to avoid leaking context between requests."""

import json
import uuid
from datetime import datetime, timezone


def request_id(headers):
    for key, value in headers.items():
        if key.lower() == "x-request-id" and value:
            return value
    return str(uuid.uuid4())


def _redact(value):
    if isinstance(value, dict):
        result = {}
        for key, item in value.items():
            normalized = key.lower().replace("-", "").replace("_", "")
            sensitive = ("token", "password", "secret", "authorization", "apikey", "cookie")
            result[key] = "[REDACTED]" if any(k in normalized for k in sensitive) else _redact(item)
        return result
    if isinstance(value, (list, tuple)):
        return [_redact(item) for item in value]
    return value


def log_event(logger, level, message, correlation_id, **fields):
    """Use a constant message and put all request data in structured fields."""
    import logging

    logger.log(
        level,
        json.dumps(
            {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "level": logging.getLevelName(level),
                "message": message,
                "correlation_id": correlation_id,
                "fields": _redact(fields),
            }
        ),
    )
