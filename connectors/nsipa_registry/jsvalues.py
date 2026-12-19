"""The few JavaScript value rules the NSIPA Registry message depends on, so this connector produces byte-for-byte the
same message as the cct-databridge Node mapper: String(v), JSON.stringify for numbers, strict equality between
numbers, and the "stable" (sorted-key) serialisation used for comparisons and hashes.
"""

from __future__ import annotations

import hashlib
import json
import math

UNDEFINED = object()  # a key that is absent, as opposed to null


def is_number(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def number_text(v) -> str:
    """Number to text as JavaScript writes it (5.0 -> "5", 0.1 -> "0.1"; NaN and infinity have no JSON form)."""
    if isinstance(v, int):
        return str(v)
    if math.isnan(v) or math.isinf(v):
        return "null"
    if v.is_integer() and abs(v) < 1e21:
        return str(int(v))
    text = repr(v)
    if "e" in text:  # 1e-07 -> 1e-7, 1e+21 stays
        mantissa, exp = text.split("e")
        sign = "-" if exp.startswith("-") else "+"
        text = f"{mantissa}e{sign}{exp.lstrip('+-').lstrip('0') or '0'}"
    return text


def js_string(v) -> str:
    """String(v)."""
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "true" if v else "false"
    if is_number(v):
        return number_text(v)
    if isinstance(v, list):
        return ",".join("" if x is None else js_string(x) for x in v)
    if isinstance(v, dict):
        return "[object Object]"
    return str(v)


def js_json(v) -> str:
    """JSON.stringify(v) for one value (strings, numbers, booleans, null)."""
    if v is None or v is UNDEFINED:
        return "null" if v is None else "undefined"
    if isinstance(v, bool):
        return "true" if v else "false"
    if is_number(v):
        return number_text(v)
    return json.dumps(v, ensure_ascii=False)


def strict_equal(a, b) -> bool:
    """a === b for JSON values."""
    if is_number(a) and is_number(b):
        return a == b
    return type(a) is type(b) and a == b


def _plain(v) -> bool:
    """True when the standard library writes v exactly as JavaScript would: only strings, integers, booleans, null,
    lists and objects with ASCII keys, and floats whose Python repr is JavaScript's text too: finite, not
    whole, with 1e-4 <= |x| < 1e16 (both then write the shortest round-trip decimal without an exponent). Anything
    else (5.0, 1e-7, NaN, UNDEFINED) takes the per-value path. Plain values take one C-level json.dumps call instead
    of one call per scalar, which was most of the time spent packing a large batch."""
    stack = [v]
    while stack:
        x = stack.pop()
        if isinstance(x, str) or x is None or isinstance(x, int):  # int covers bool
            continue
        if isinstance(x, float):
            if math.isfinite(x) and not x.is_integer() and 1e-4 <= abs(x) < 1e16:
                continue
            return False
        if isinstance(x, dict):
            for k in x:
                if not (isinstance(k, str) and k.isascii()):
                    return False
            stack.extend(x.values())
        elif isinstance(x, list):
            stack.extend(x)
        else:
            return False
    return True


def stable(v) -> str:
    """Sorted-key serialisation (cct-databridge records.stable). For ASCII keys, code-point order (sort_keys) is the
    same as UTF-16 order."""
    if isinstance(v, (dict, list)) and _plain(v):
        return json.dumps(v, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return _stable(v)


def _stable(v) -> str:
    if isinstance(v, list):
        return "[" + ",".join(_stable(x) for x in v) + "]"
    if isinstance(v, dict):
        return "{" + ",".join(json.dumps(k, ensure_ascii=False) + ":" + _stable(v[k]) for k in sorted(v, key=_utf16)) + "}"
    return js_json(v)


def stable_hash(v) -> str:
    return hashlib.sha256(stable(v).encode("utf-8")).hexdigest()


def _utf16(s: str):
    """Array.prototype.sort order (UTF-16 code units)."""
    return s.encode("utf-16-be")


def sort_js(values: list[str]) -> list[str]:
    return sorted(values, key=_utf16)


def compact(v) -> str:
    """JSON.stringify(v): no spaces, keys in insertion order, numbers as JavaScript writes them."""
    if isinstance(v, (dict, list)) and _plain(v):
        return json.dumps(v, ensure_ascii=False, separators=(",", ":"))
    return _compact(v)


def _compact(v) -> str:
    if isinstance(v, dict):
        return "{" + ",".join(json.dumps(k, ensure_ascii=False) + ":" + _compact(x) for k, x in v.items()) + "}"
    if isinstance(v, list):
        return "[" + ",".join(_compact(x) for x in v) + "]"
    return js_json(v)
