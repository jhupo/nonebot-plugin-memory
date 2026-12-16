"""UTC timestamps, identifiers and keyed digests shared across domains."""

from __future__ import annotations

import hashlib
import hmac
import json
from datetime import datetime, timezone
from itertools import islice
from uuid import uuid4


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def db_utc(value: datetime) -> datetime:
    """SQLite returns naive UTC. Host input still goes through strict as_utc."""
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def new_id() -> str:
    return str(uuid4())


def keyed_digest(key: bytes, obj: object) -> str:
    value = json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    return hmac.new(key, value.encode("utf-8"), hashlib.sha256).hexdigest()


def as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("datetime must be timezone-aware")
    return value.astimezone(timezone.utc)


def batches(items, size):
    """Bound SQL parameter counts without materializing an entire iterable."""
    iterator = iter(items)
    while group := tuple(islice(iterator, size)):
        yield group
