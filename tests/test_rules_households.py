"""Duplicates within one file, and whole-household rules."""

import json
from pathlib import Path

from databridge_tasks.rules import FAILED, VALID, KeyRow, check_household, find_duplicates, load_rules

NASSCO = load_rules(json.loads((Path(__file__).parent / "data" / "nassco_mapping.json").read_text(encoding="utf-8")))


def kr(row_no, primary=None, fallback=None, status=VALID, serial="H1"):
    return KeyRow(row_no, serial, status, primary, fallback)


# ---- duplicates -------------------------------------------------------------------------------------------------

def test_same_primary_key_repeats_first_row():
    out = find_duplicates(NASSCO, [kr(2, "n1", "a"), kr(3, "n2", "b"), kr(4, "n1", "c")])
    assert [(d.row_no, d.of_row, d.field) for d in out] == [(4, 2, "nin")]
    assert out[0].reason == "Same NIN as row 2"


def test_fallback_key_used_without_primary():
    out = find_duplicates(NASSCO, [kr(2, None, "a"), kr(3, None, "a")])
    assert [(d.row_no, d.of_row, d.field) for d in out] == [(3, 2, "given_name")]


def test_row_without_nin_repeats_a_row_with_nin_and_same_person():
    assert [(d.row_no, d.of_row) for d in find_duplicates(NASSCO, [kr(2, "n1", "a"), kr(3, None, "a")])] == [(3, 2)]


def test_different_nin_same_name_is_not_a_duplicate():
    assert find_duplicates(NASSCO, [kr(2, "n1", "a"), kr(3, "n2", "a")]) == []


def test_failed_rows_take_no_part():
    assert find_duplicates(NASSCO, [kr(2, "n1", status=FAILED), kr(3, "n1")]) == []


def test_three_copies_all_point_to_the_first():
    assert [(d.row_no, d.of_row) for d in find_duplicates(NASSCO, [kr(2, "n"), kr(5, "n"), kr(9, "n")])] == [(5, 2), (9, 2)]


# ---- households -------------------------------------------------------------------------------------------------

def member(rel="1", given="Ada", consent=True, **over):
    rec = {"nsr_household_serial": "H1", "relationship_to_head": rel, "given_name": given, "family_name": "Obi",
           "consent_to_share_data": consent, "household_address": "1 Road"}
    rec.update(over)
    return rec


def codes(result):
    return [i["rule"] for i in result.issues]


def test_complete_household_gets_member_count_name_and_head_flag():
    res = check_household(NASSCO, "H1", [member("1", "Ada"), member("2", "Ben"), member("3", "Cy")])
    assert res.ok and res.name == "Ada Obi"
    assert [m["member_count"] for m in res.members] == [3, 3, 3]
    assert {m["household_name"] for m in res.members} == {"Ada Obi"}
    assert [m["is_household_head"] for m in res.members] == [True, False, False]


def test_no_head():
    assert codes(check_household(NASSCO, "H1", [member("2"), member("3")])) == ["NO_HEAD"]


def test_multiple_heads():
    assert codes(check_household(NASSCO, "H1", [member("1"), member("1", "Ben")])) == ["MULTIPLE_HEADS"]


def test_consent_not_given_and_missing():
    assert "CONSENT_NOT_GIVEN" in codes(check_household(NASSCO, "H1", [member("1"), member("2", consent=False)]))
    assert "CONSENT_MISSING" in codes(check_household(NASSCO, "H1", [member("1"), member("2", consent=None)]))


def test_household_fields_must_agree():
    res = check_household(NASSCO, "H1", [member("1"), member("2", household_address="2 Road")])
    assert codes(res) == ["HOUSEHOLD_FIELD_CONFLICT"] and res.issues[0]["field"] == "household_address"


def test_max_members_from_mapping():
    rules = load_rules({**NASSCO.raw, "household": {**NASSCO.household, "max_members": 2}})
    assert "TOO_MANY_MEMBERS" in codes(check_household(rules, "H1", [member("1"), member("2"), member("3")]))


def test_head_rule_follows_mapping():
    rules = load_rules({**NASSCO.raw, "household": {**NASSCO.household, "head": {"field": "relationship_to_head", "code": "9"}}})
    assert check_household(rules, "H1", [member("9"), member("2")]).ok
