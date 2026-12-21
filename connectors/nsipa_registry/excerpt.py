"""A redacted excerpt of an NSIPA Registry answer, stored with every send attempt so a person can see what came back.

Never the signature, never personal fields:
- a JSON answer keeps the values of the acknowledgement keys only (header, status, reason codes and messages,
  ack_status, correlation_id, message IDs, timestamps, error codes and messages, counts); every other value is
  replaced with "[redacted]" (the keys stay, so the shape is visible), and lists and objects are walked;
- any other answer (an HTML error page, plain text) is kept as text;
- in what is kept: the signature is removed, runs of 6 or more digits (IDs, NINs, phone and account numbers) and
  email addresses are masked, except in the values of the NO_DIGIT_MASK keys (correlation_id, timestamp), which
  are the registry's own references and carry no personal data;
- at most `limit` bytes of UTF-8 (the destination's response_excerpt_bytes, default 2048), cut on a character
  boundary and marked "…[cut]".
"""

from __future__ import annotations

import json
import re

REDACTED = "[redacted]"
CUT = "…[cut]"
KEEP = frozenset({
    "header", "message", "action", "status", "status_reason_code", "status_reason_message", "message_id",
    "response_message_id", "sender_id", "receiver_id", "timestamp", "ack_status", "correlation_id", "error", "errors",
    "code", "detail", "details", "reason", "description", "total_count", "completed_count", "version",
})
# Kept whole (signature and emails are still removed): masking their digits makes them useless for tracing.
NO_DIGIT_MASK = frozenset({"correlation_id", "timestamp"})
_DIGITS = re.compile(r"\d{6,}")
_EMAIL = re.compile(r"[\w.+-]+@[\w-]+(\.[\w-]+)+")


def _clean(text: str, signature: str, mask_digits: bool = True) -> str:
    if signature:
        text = text.replace(signature, REDACTED)
    if mask_digits:
        text = _DIGITS.sub(REDACTED, text)
    return _EMAIL.sub(REDACTED, text)


def _walk(value, keep: bool, signature: str, key: str | None = None):
    if isinstance(value, dict):
        return {k: _walk(v, keep and k in KEEP, signature, k) for k, v in value.items()}
    if isinstance(value, list):
        return [_walk(v, keep, signature, key) for v in value]
    if value is None or isinstance(value, bool):
        return value
    if not keep:
        return REDACTED
    if isinstance(value, str):
        return _clean(value, signature, mask_digits=key not in NO_DIGIT_MASK)
    return value


def _cap(text: str, limit: int) -> str:
    data = text.encode("utf-8")
    if len(data) <= limit:
        return text
    room = max(0, limit - len(CUT.encode("utf-8")))
    return data[:room].decode("utf-8", errors="ignore") + CUT


def response_excerpt(raw: bytes | None, signature: str, limit: int = 2048) -> str | None:
    """The excerpt of an answer's body, or None when there was no body."""
    if raw is None:
        return None
    text = raw.decode("utf-8", errors="replace")
    try:
        parsed = json.loads(text)
    except ValueError:
        return _cap(_clean(" ".join(text.split()), signature), limit)
    # Top level: an object's keys are judged one by one; a bare value or list is not an acknowledgement.
    kept = _walk(parsed, isinstance(parsed, dict), signature)
    return _cap(json.dumps(kept, ensure_ascii=False, separators=(",", ":")), limit)
