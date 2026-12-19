"""One test (or more) per row rule: clean, map, validate. Rules come from the mapping JSON, never from code."""

import datetime as dt
import json
from pathlib import Path

import pytest

from databridge_tasks.rules import check_row, load_rules
from databridge_tasks.rules.row import clean_cell, looks_like_formula

TODAY = dt.date(2026, 12, 18)
NASSCO = json.loads((Path(__file__).parent / "data" / "nassco_mapping.json").read_text(encoding="utf-8"))


def mapping(fields, **extra):
    base = {
        "fields": [dict({"fill": "source", "source_column": f["name"], "required": "no", "type": "string"}, **f) for f in fields],
        "code_lists": {"sex": [{"code": "0", "label": "Male"}, {"code": "1", "label": "Female"}],
                       "rel": [{"code": "1", "label": "Head"}, {"code": "2", "label": "Spouse’s child"}],
                       "crop": [{"code": "1", "label": "Maize"}, {"code": "2", "label": "Rice"}],
                       "labor_a": [{"code": "11", "label": "Farming"}], "labor_b": [{"code": "21", "label": "Mining"}]},
        "code_list_match": {"accept": ["code", "label"], "case_sensitive": False, "store": "code"},
        "boolean_values": {"true": ["1", "yes", "y", "true"], "false": ["0", "no", "n", "false"]},
        "formula_prefixes": ["=", "+", "-", "@"],
        "masked_value_pattern": "\\*{3,}",
        "date_formats": ["%Y-%m-%d", "%d/%m/%Y"],
        "household": {"key_field": "serial"},
        "duplicate_key": {"primary": ["nin"], "fallback": ["given_name", "birth_date", "serial"]},
        "record_id": {"prefix": "UPL-", "length": 20, "person_fields": ["nin"], "fallback_fields": ["given_name", "birth_date"]},
        "transforms": {"phone_e164": {"pattern": "^0([789][01]\\d{8})$", "replace": "+234\\1"}},
    }
    base.update(extra)
    return load_rules(base)


def run(rules, **cells):
    return check_row(rules, {k: v for k, v in cells.items()}, TODAY)


def rules_of(res):
    return {(i["rule"], i["field"]) for i in res.issues}


# ---- clean ------------------------------------------------------------------------------------------------------

def test_clean_trims_and_removes_invisible_characters():
    assert clean_cell("﻿  Ada​ \x07") == "Ada"
    assert clean_cell(None) == ""
    assert clean_cell(12) == 12


def test_clean_drops_apostrophe_that_hides_a_formula_so_it_is_still_refused():
    assert clean_cell("'=SUM(A1)") == "=SUM(A1)"
    assert clean_cell("'quoted") == "'quoted"


def test_string_spaces_are_collapsed():
    r = mapping([{"name": "addr"}])
    assert run(r, addr="1   Market    Road").record["addr"] == "1 Market Road"


# ---- formula refusal --------------------------------------------------------------------------------------------

@pytest.mark.parametrize("value", ["=1+1", "+cmd", "-x", "@SUM(A1)", "=HYPERLINK(\"x\")"])
def test_formula_values_are_refused(value):
    r = mapping([{"name": "addr"}])
    res = run(r, addr=value)
    assert res.record is None and ("FIELD_VALIDATION_FAILED", "addr") in rules_of(res)
    assert "formula" in res.issues[0]["reason"]


@pytest.mark.parametrize("value", ["+2348012345678", "-5", "+1.5"])
def test_signed_numbers_are_not_formulas(value):
    assert not looks_like_formula(value, ("=", "+", "-", "@"))


# ---- required ---------------------------------------------------------------------------------------------------

def test_required_field_missing():
    r = mapping([{"name": "given_name", "required": "yes"}])
    res = run(r, given_name="   ")
    assert rules_of(res) == {("REQUIRED_FIELD_MISSING", "given_name")}


def test_optional_blank_is_left_out():
    r = mapping([{"name": "email"}])
    assert "email" not in run(r, email="").record


# ---- types ------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw,expected", [("1", True), ("Yes", True), ("y", True), ("TRUE", True), ("0", False), ("no", False), ("N", False)])
def test_boolean_values_from_mapping(raw, expected):
    r = mapping([{"name": "consent", "type": "boolean"}])
    assert run(r, consent=raw).record["consent"] is expected


def test_boolean_refuses_other_text():
    r = mapping([{"name": "consent", "type": "boolean"}])
    assert ("FIELD_VALIDATION_FAILED", "consent") in rules_of(run(r, consent="maybe"))


def test_integer_accepts_whole_numbers_and_spreadsheet_floats():
    r = mapping([{"name": "rooms", "type": "integer"}])
    assert run(r, rooms="3").record["rooms"] == 3
    assert run(r, rooms=3.0).record["rooms"] == 3
    assert ("FIELD_VALIDATION_FAILED", "rooms") in rules_of(run(r, rooms="2.5"))
    assert ("FIELD_VALIDATION_FAILED", "rooms") in rules_of(run(r, rooms="three"))


def test_decimal():
    r = mapping([{"name": "lat", "type": "decimal"}])
    assert run(r, lat="9.0765").record["lat"] == pytest.approx(9.0765)
    assert ("FIELD_VALIDATION_FAILED", "lat") in rules_of(run(r, lat="north"))


def test_date_formats_from_mapping():
    r = mapping([{"name": "birth_date", "type": "date"}])
    assert run(r, birth_date="1985-09-13").record["birth_date"] == "1985-09-13"
    assert run(r, birth_date="13/09/1985").record["birth_date"] == "1985-09-13"
    assert run(r, birth_date=dt.datetime(1985, 9, 13)).record["birth_date"] == "1985-09-13"
    assert run(r, birth_date="1985-09-13 00:00:00").record["birth_date"] == "1985-09-13"
    assert ("FIELD_VALIDATION_FAILED", "birth_date") in rules_of(run(r, birth_date="1985-13-45"))


def test_date_not_in_future_and_age_limit():
    r = mapping([{"name": "birth_date", "type": "date", "not_future": True, "max_age_years": 120}])
    assert "in the future" in run(r, birth_date="2027-01-01").issues[0]["reason"]
    assert "over 120" in run(r, birth_date="1900-01-01").issues[0]["reason"]
    assert run(r, birth_date="1906-12-18").record is not None  # exactly 120


# ---- code lists: labels or codes, any case, stored as codes ------------------------------------------------------

@pytest.mark.parametrize("raw", ["1", "Female", "female", "  FEMALE "])
def test_code_list_accepts_code_or_label_any_case(raw):
    r = mapping([{"name": "gender", "type": "enum", "code_list": "sex"}])
    assert run(r, gender=raw).record["gender"] == "1"


def test_code_list_label_with_curly_apostrophe():
    r = mapping([{"name": "rel", "type": "enum", "code_list": "rel"}])
    assert run(r, rel="spouse's   child").record["rel"] == "2"


def test_code_list_unknown_value():
    r = mapping([{"name": "gender", "type": "enum", "code_list": "sex"}])
    res = run(r, gender="Other")
    assert ("FIELD_VALIDATION_FAILED", "gender") in rules_of(res)
    assert "not in code list sex" in res.issues[0]["reason"]


def test_code_list_labels_refused_when_mapping_accepts_codes_only():
    r = mapping([{"name": "gender", "type": "enum", "code_list": "sex"}],
                code_list_match={"accept": ["code"], "case_sensitive": False})
    assert run(r, gender="Female").record is None


def test_multi_value_split_and_mapped():
    r = mapping([{"name": "crops", "type": "enum_multi", "code_list": "crop"}])
    assert run(r, crops="Maize; rice|1").record["crops"] == ["1", "2", "1"]
    assert ("FIELD_VALIDATION_FAILED", "crops") in rules_of(run(r, crops="Maize;Cassava"))


def test_field_with_several_code_lists():
    r = mapping([{"name": "subsector", "type": "enum", "code_lists_any": ["labor_a", "labor_b"]}])
    assert run(r, subsector="mining").record["subsector"] == "21"
    assert run(r, subsector="11").record["subsector"] == "11"


# ---- regex, ranges, length, masked, transforms -------------------------------------------------------------------

def test_regex():
    r = mapping([{"name": "nin", "regex": "^\\d{11}$"}])
    assert run(r, nin="12345678901").record["nin"] == "12345678901"
    res = run(r, nin="1234")
    assert ("FIELD_VALIDATION_FAILED", "nin") in rules_of(res) and "format rule" in res.issues[0]["reason"]


def test_range_error_and_warning_range():
    r = mapping([{"name": "lat", "type": "decimal", "range": [-90, 90], "warn_range": [4, 14]}])
    assert ("FIELD_VALIDATION_FAILED", "lat") in rules_of(run(r, lat="95"))
    res = run(r, lat="20")
    assert res.record is not None and res.warnings[0]["rule"] == "OUT_OF_EXPECTED_RANGE"


def test_max_length():
    r = mapping([{"name": "addr", "max_length": 10}])
    assert ("FIELD_VALIDATION_FAILED", "addr") in rules_of(run(r, addr="x" * 11))


def test_masked_value():
    r = mapping([{"name": "nin"}])
    assert ("MASKED_VALUE", "nin") in rules_of(run(r, nin="*******8901"))


def test_titlecase_and_phone_transform():
    r = mapping([{"name": "given_name", "transform": "titlecase"}, {"name": "phone", "transform": "phone_e164"}])
    rec = run(r, given_name="aDA  obi", phone="08012345678").record
    assert rec["given_name"] == "Ada Obi" and rec["phone"] == "+2348012345678"


# ---- conditional rules ------------------------------------------------------------------------------------------

def test_conditional_rules():
    r = mapping(
        [{"name": "has_nin", "type": "boolean"}, {"name": "nin_type"}, {"name": "nin"}, {"name": "account"}, {"name": "bank"}],
        conditional_rules=[
            {"id": "a", "when": [{"field": "has_nin", "equals": True}], "require": ["nin_type"], "message": "nin_type is required"},
            {"id": "b", "when": [{"field": "has_nin", "equals": True}, {"field": "nin_type", "equals": "1"}], "require": ["nin"], "message": "nin is required"},
            {"id": "c", "when": [{"field": "account", "present": True}], "require": ["bank"], "message": "bank is required"},
        ])
    assert rules_of(run(r, has_nin="yes")) == {("REQUIRED_FIELD_MISSING", "nin_type")}
    assert rules_of(run(r, has_nin="yes", nin_type="1")) == {("REQUIRED_FIELD_MISSING", "nin")}
    assert run(r, has_nin="no").record is not None
    assert rules_of(run(r, account="0123456789")) == {("REQUIRED_FIELD_MISSING", "bank")}


# ---- household key, keys, record id -----------------------------------------------------------------------------

def test_household_serial_pattern():
    r = mapping([{"name": "serial"}], household={"key_field": "serial", "key_pattern": "^[A-Za-z0-9._/-]{1,100}$"})
    assert run(r, serial="HH-001/2").record is not None
    assert ("FIELD_VALIDATION_FAILED", "serial") in rules_of(run(r, serial="HH 001"))


def test_duplicate_keys_normalised():
    r = mapping([{"name": "nin"}, {"name": "given_name"}, {"name": "birth_date", "type": "date"}, {"name": "serial"}])
    a = run(r, given_name="ADA", birth_date="1990-01-01", serial="H1")
    b = run(r, given_name=" ada ", birth_date="01/01/1990", serial="H1")
    assert a.primary_key is None and a.fallback_key == b.fallback_key
    assert run(r, nin="12345678901").primary_key is not None


def test_record_id_is_stable_and_uses_nin_or_name():
    r = mapping([{"name": "nin"}, {"name": "given_name"}, {"name": "birth_date"}, {"name": "serial"}])
    a = run(r, nin="12345678901", serial="H1").record["internal_record_id"]
    assert a == run(r, nin="12345678901", serial="H1").record["internal_record_id"]
    assert a.startswith("UPL-") and len(a) == 24
    assert run(r, given_name="Ada", birth_date="1990-01-01", serial="H1").record["internal_record_id"] != a


# ---- the real NASSCO mapping ---------------------------------------------------------------------------------------

def nassco_row(**over):
    row = {"nsr_household_serial": "SYN-HH-1", "household_address": "1 Market Road", "consent_to_share_data": "1",
           "state_id": "NG-KN", "state_name": "Kano", "lga_id": "NG-KN-29", "lga_name": "LGA", "ward": "Ward 9",
           "community": "C", "given_name": "Ngozi", "family_name": "Testperson", "birth_date": "1985-09-13",
           "gender": "Female", "relationship_to_head": "1", "has_valid_nin": "1", "nin_type": "1", "nin": "99005000000"}
    row.update(over)
    return row


def test_nassco_valid_row_maps_labels_to_codes_and_fills_constants():
    r = load_rules(NASSCO)
    res = check_row(r, nassco_row(), TODAY)
    assert res.issues == [] and res.record["gender"] == "0"  # Female is code 0 in the sex list
    assert res.record["is_household_head"] is True and res.record["country_code"] == "NG"


def test_nassco_bad_nin():
    r = load_rules(NASSCO)
    assert ("FIELD_VALIDATION_FAILED", "nin") in rules_of(check_row(r, nassco_row(nin="123"), TODAY))
