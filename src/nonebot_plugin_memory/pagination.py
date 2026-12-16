"""Signed, expiring keyset cursors for management APIs."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
from datetime import datetime, timedelta

from ._utils import db_utc, utc_now


def encode_cursor(
    key: bytes,
    *,
    binding: dict,
    position: list,
    lifetime: timedelta = timedelta(minutes=15),
) -> str:
    payload = json.dumps(
        {
            "binding": binding,
            "position": position,
            "expires": int((utc_now() + lifetime).timestamp()),
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode()
    mac = hmac.digest(key, payload, hashlib.sha256)
    return base64.urlsafe_b64encode(payload + mac).decode().rstrip("=")


def decode_cursor(key: bytes, token: str, *, binding: dict) -> list:
    if not isinstance(token, str) or len(token) > 8192:
        raise ValueError("invalid cursor")
    try:
        raw = base64.b64decode(token + "=" * (-len(token) % 4), altchars=b"-_", validate=True)
        if len(raw) <= 32:
            raise ValueError()
        payload, mac = raw[:-32], raw[-32:]
        if not hmac.compare_digest(mac, hmac.digest(key, payload, hashlib.sha256)):
            raise ValueError()
        data = json.loads(payload)
        if (
            set(data) != {"binding", "position", "expires"}
            or data["binding"] != binding
            or type(data["expires"]) is not int
            or data["expires"] <= int(utc_now().timestamp())
            or not isinstance(data["position"], list)
        ):
            raise ValueError()
        return data["position"]
    except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("invalid or expired cursor") from exc


async def page(
    session,
    memory,
    access,
    target,
    statement,
    columns,
    limit,
    cursor,
    *,
    operation,
    descending=False,
    **filters,
):
    """A signed (timestamp, ID[, revision]) keyset, bound to one caller and query."""
    from sqlalchemy import tuple_

    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")
    binding = dict(
        operation=operation,
        deployment=memory.config.memory_namespace,
        scope=[target.namespace, target.key],
        principal=access.principal_id,
        conversation=access.conversation_key,
        audience=list(access.audience),
        policy_version=access.policy_version,
        grant_id=access.grant_id,
        limit=limit,
        **filters,
    )
    if cursor is not None:
        pos = decode_cursor(memory._key, cursor, binding=binding)
        if len(pos) != len(columns) or not all(isinstance(v, str) for v in pos):
            raise ValueError("invalid cursor position")
        pos[0] = datetime.fromisoformat(pos[0])
        if pos[0].utcoffset() is None:
            raise ValueError("invalid cursor position")
        if len(pos) == 3:
            pos[2] = int(pos[2])
        key = tuple_(*columns)
        statement = statement.where(key < tuple(pos) if descending else key > tuple(pos))
    order = [col.desc() if descending else col for col in columns]
    rows = (await session.scalars(statement.order_by(*order).limit(limit + 1))).all()
    if len(rows) <= limit:
        return rows, None
    last = rows[limit - 1]
    position = [
        db_utc(last.created_at).isoformat(),
        *(str(getattr(last, c.key)) for c in columns[1:]),
    ]
    return rows[:limit], encode_cursor(memory._key, binding=binding, position=position)
