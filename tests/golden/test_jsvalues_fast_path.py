"""The one-call json.dumps fast path of compact() and stable() must give byte-for-byte what the per-value
(JavaScript-exact) path gives, and must step aside for values the standard library writes differently."""

import random

from connectors.nsipa_registry import jsvalues as js

WORDS = ["a", "Zed", "ñandú", "naïve", "😀 emoji", 'quote " and \\ slash', "line\nbreak", " ", "tab\t", "\x01", ""]


FLOATS = [0.0001, 0.12345, 9.7095, -7.5042, 123456789012345.6, 3.3e-3, 0.1 + 0.2, 1 / 3]


def _value(rng: random.Random, depth: int = 0):
    """Random JSON values of the plain kind (fast path allowed)."""
    kind = rng.randrange(8 if depth < 3 else 6)
    if kind == 0:
        return rng.choice(WORDS) + rng.choice(["", str(rng.randint(0, 99))])
    if kind == 1:
        return rng.randint(-10**12, 10**12)
    if kind == 2:
        return rng.choice([True, False])
    if kind == 3:
        return None
    if kind == 4:
        return rng.choice(FLOATS)
    if kind == 5:
        return rng.choice(WORDS)
    if kind == 6:
        return {rng.choice(["name", "Age", "b", "a_b", "z9", "_x"]) + str(i): _value(rng, depth + 1)
                for i in range(rng.randint(0, 5))}
    return [_value(rng, depth + 1) for _ in range(rng.randint(0, 5))]


def test_fast_path_matches_the_javascript_path():
    rng = random.Random(7)
    for _ in range(3000):
        v = {"root": _value(rng)}
        assert js._plain(v)
        assert js.compact(v) == js._compact(v)
        assert js.stable(v) == js._stable(v)


def test_floats_javascript_writes_differently_take_the_javascript_path():
    for f in (5.0, -0.0, 1e-7, 0.00009, 1e16, 2.5e17, float("nan"), float("inf")):
        assert not js._plain({"a": f})
        assert js.compact({"a": f}) == js._compact({"a": f})
    assert js.compact({"a": 5.0, "b": [0.1, 1e-7]}) == '{"a":5,"b":[0.1,1e-7]}'


def test_floats_non_ascii_keys_and_undefined_take_the_javascript_path():
    assert js.compact({"a": 5.0, "b": [0.1, 1e-7]}) == '{"a":5,"b":[0.1,1e-7]}'
    assert js.stable({"Ａ": 1, "\U0001f600": 2}) == js._stable({"Ａ": 1, "\U0001f600": 2})
    assert js.stable({"Ａ": 1, "\U0001f600": 2}).index("\U0001f600") < js.stable({"Ａ": 1, "\U0001f600": 2}).index("Ａ")
    assert not js._plain({"a": js.UNDEFINED})
