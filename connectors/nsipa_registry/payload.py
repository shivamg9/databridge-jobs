"""The OpenG2P request envelope: {header: {message_id, sender_id, timestamp}, signature, message}, and how
households are packed into messages within the household and byte limits."""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone

from .jsvalues import compact

FORMATS = ("single", "records", "array")
ENVELOPE_BYTES = 1024  # room for the header and signature when sizing a message


def iso_seconds(ms: int) -> str:
    """ISO-8601 UTC without milliseconds, as in the spec examples ("2026-11-04T15:36:27Z")."""
    return datetime.fromtimestamp(ms // 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def message_id(timestamp_ms: int, idempotency_key: str) -> str:
    """CCTDB-<ms>-<12 hex>, the cct-databridge shape. The hex part comes from the delivery's idempotency key instead
    of random bytes, so a rebuilt delivery has the same ID and every attempt reuses it."""
    return f"CCTDB-{timestamp_ms}-{hashlib.sha256(idempotency_key.encode()).hexdigest()[:12]}"


def build_envelope(*, messages: list[dict], format: str, message_id: str, timestamp_ms: int, partner_id: str,
                   signature: str) -> dict:
    if format not in FORMATS:
        raise ValueError(f"format must be one of {', '.join(FORMATS)}")
    if format == "single" and len(messages) != 1:
        raise ValueError("A single submission carries exactly one household")
    if not messages:
        raise ValueError("No households to send")
    if not signature:
        raise ValueError("signature must be non-empty")
    body = messages[0] if format == "single" else {"records": messages} if format == "records" else messages
    return {"header": {"message_id": message_id, "sender_id": partner_id, "timestamp": iso_seconds(timestamp_ms)},
            "signature": signature, "message": body}


def message_bytes(message: dict) -> int:
    return len(compact(message).encode("utf-8")) + 1


def pack(sized: list[tuple[object, int]], max_households: int, max_body_bytes: int) -> list[list]:
    """Groups (item, bytes) in order into messages within the household and byte limits."""
    out, group, size = [], [], ENVELOPE_BYTES
    for item, n in sized:
        if group and (len(group) >= max_households or size + n > max_body_bytes):
            out.append(group)
            group, size = [], ENVELOPE_BYTES
        group.append(item)
        size += n
    if group:
        out.append(group)
    return out
