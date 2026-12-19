"""One row: clean -> map -> validate. Pure functions; every rule reads the mapping (see config.py).

Rule codes follow cct-databridge (prototype/engine.js validateCanonical, server/records.js):
REQUIRED_FIELD_MISSING, FIELD_VALIDATION_FAILED, TRANSFORMATION_FAILED, MASKED_VALUE, plus warnings that never fail a row.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import unicodedata
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import Any

from .config import FieldRule, MappingRules, label_key

# Control characters and invisible marks that spreadsheets carry along (engine.js cleanCell).
_INVISIBLE = re.compile("[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f​-‍⁠﻿]")
_SPACES = re.compile(r"\s+")
_NUMBER_START = re.compile(r"^[+-]?\d")


def issue(rule: str, field_name: str | None, reason: str) -> dict:
    return {"rule": rule, "field": field_name, "reason": reason}


def clean_cell(value: Any) -> Any:
    """Text: NFC, invisible characters removed, trimmed, and an apostrophe that only protects a formula dropped
    (so the formula is still seen and refused). Dates and numbers from XLSX pass through unchanged."""
    if value is None:
        return ""
    if not isinstance(value, str):
        return value
    s = _INVISIBLE.sub("", unicodedata.normalize("NFC", value)).strip()
    if len(s) > 1 and s[0] == "'" and s[1] in "=+-@":
        s = s[1:]
    return s


def is_blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value.strip() == "") or (isinstance(value, list) and not value)


def looks_like_formula(value: Any, prefixes: tuple[str, ...]) -> bool:
    """=, +, - or @ at the start, unless it is a signed number (engine.js looksLikeFormula)."""
    if not isinstance(value, str) or not prefixes:
        return False
    s = value.strip()
    return s.startswith(prefixes) and not _NUMBER_START.match(s)


# ---- map: one cell to a stored value -------------------------------------------------------------------------

class Refused(ValueError):
    """The cell cannot be converted; the message is the reason shown to the operator."""


def _text(value: Any) -> str:
    if isinstance(value, float) and value.is_integer():
        value = int(value)  # XLSX numbers like 8012345678.0 that are really text
    return _SPACES.sub(" ", str(value)).strip()


def _apply_transform(rules: MappingRules, name: str | None, value: str) -> str:
    if not name:
        return value
    if name == "titlecase":
        return " ".join(w[:1].upper() + w[1:].lower() for w in value.split(" "))
    spec = rules.transforms.get(name) or {}
    if spec.get("pattern"):
        return re.sub(spec["pattern"], spec.get("replace", r"\g<0>"), value)
    return value


def _to_code(rules: MappingRules, f: FieldRule, value: str) -> str:
    for list_name in f.code_lists:
        hit = rules.code_lists[list_name].to_code(value, rules.case_sensitive)
        if hit is not None:
            return hit
    return value  # left as given; validation says it is not in the code list


def _to_date(rules: MappingRules, value: Any) -> str:
    if isinstance(value, dt.datetime):
        return value.date().isoformat()
    if isinstance(value, dt.date):
        return value.isoformat()
    s = _text(value)
    if len(s) >= 19 and s[10] in " T":  # a spreadsheet date with a time part
        s = s[:10]
    for fmt in rules.date_formats:
        try:
            return dt.datetime.strptime(s, fmt).date().isoformat()
        except ValueError:
            continue
    raise Refused("is not a valid date")


def _to_number(value: Any, integer: bool) -> int | float:
    if isinstance(value, bool):
        raise Refused("is not a number")
    if isinstance(value, (int, float)):
        n = Decimal(str(value))
    else:
        try:
            n = Decimal(_text(value).replace(",", ""))
        except InvalidOperation:
            raise Refused("is not a whole number" if integer else "is not a number") from None
    if not n.is_finite():
        raise Refused("is not a number")
    if integer:
        if n != n.to_integral_value():
            raise Refused("is not a whole number")
        return int(n)
    return float(n)


def convert(rules: MappingRules, f: FieldRule, value: Any) -> Any:
    """The stored value for one non-blank cell. Code lists accept codes or labels, any case, and store the code."""
    if f.type == "boolean":
        key = _text(value).lower()
        if key in rules.true_values:
            return True
        if key in rules.false_values:
            return False
        raise Refused("is not a yes/no value")
    if f.type == "integer":
        return _to_number(value, integer=True)
    if f.type == "decimal":
        return _to_number(value, integer=False)
    if f.type == "date":
        return _to_date(rules, value)
    text = _text(value)
    if f.type == "enum":
        return _to_code(rules, f, text)
    if f.type == "enum_multi":
        return [_to_code(rules, f, p.strip()) for p in rules.separators.split(text) if p.strip()]
    return _apply_transform(rules, f.transform, text)


# ---- validate -------------------------------------------------------------------------------------------------

def _check_value(rules: MappingRules, f: FieldRule, v: Any, today: dt.date, errors: list, warnings: list) -> None:
    name = f.name
    values = v if isinstance(v, list) else [v]
    if f.code_lists:
        allowed = [rules.code_lists[n].codes for n in f.code_lists]
        for x in values:
            if not any(str(x) in codes for codes in allowed):
                errors.append(issue("FIELD_VALIDATION_FAILED", name, f"{name}: '{x}' is not in code list {', '.join(f.code_lists)}"))
    if isinstance(v, str):
        if f.regex and not f.regex.search(v):
            errors.append(issue("FIELD_VALIDATION_FAILED", name, f"{name} fails format rule {f.regex.pattern}"))
        if f.max_length and len(v) > f.max_length:
            errors.append(issue("FIELD_VALIDATION_FAILED", name, f"{name} longer than {f.max_length} characters"))
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        if f.range and not (f.range[0] <= v <= f.range[1]):
            errors.append(issue("FIELD_VALIDATION_FAILED", name, f"{name} outside range {_num(f.range[0])}..{_num(f.range[1])}"))
        elif f.warn_range and not (f.warn_range[0] <= v <= f.warn_range[1]):
            warnings.append(issue("OUT_OF_EXPECTED_RANGE", name, f"{name} outside {_num(f.warn_range[0])}..{_num(f.warn_range[1])}"))
    if f.type == "date" and isinstance(v, str):
        d = dt.date.fromisoformat(v)
        if f.not_future and d > today:
            errors.append(issue("FIELD_VALIDATION_FAILED", name, f"{name} is in the future"))
        elif f.max_age_years and _years_between(d, today) > f.max_age_years:
            errors.append(issue("FIELD_VALIDATION_FAILED", name, f"{name} implies age over {f.max_age_years}"))


def _num(x: float) -> str:
    return str(int(x)) if float(x).is_integer() else str(x)


def _years_between(born: dt.date, today: dt.date) -> int:
    return today.year - born.year - ((today.month, today.day) < (born.month, born.day))


def _condition_met(rec: dict, cond: dict) -> bool:
    v = rec.get(cond["field"])
    if "equals" in cond:
        return v == cond["equals"] or (not isinstance(v, bool) and str(v) == str(cond["equals"]))
    if cond.get("present"):
        return not is_blank(v)
    return False


def check_conditionals(rules: MappingRules, rec: dict) -> list[dict]:
    out = []
    for rule in rules.conditional_rules:
        if all(_condition_met(rec, c) for c in rule.get("when", [])):
            missing = [r for r in rule.get("require", []) if is_blank(rec.get(r))]
            for name in missing:
                out.append(issue("REQUIRED_FIELD_MISSING", name, rule.get("message") or f"{name} is required"))
    return out


# ---- one row --------------------------------------------------------------------------------------------------

@dataclass
class RowResult:
    record: dict | None  # None when the row failed
    serial: str
    issues: list[dict] = field(default_factory=list)
    warnings: list[dict] = field(default_factory=list)
    primary_key: str | None = None  # normalised duplicate key (primary fields), when every primary field has a value
    fallback_key: str | None = None


def _key(rec: dict, names: list[str]) -> str | None:
    parts = []
    for n in names:
        v = rec.get(n)
        if is_blank(v):
            return None
        parts.append(label_key(v))
    return json.dumps(parts, ensure_ascii=False)


def record_id(rules: MappingRules, rec: dict, serial: str) -> str:
    """UPL- + sha256(serial|person)[:20], person = the NIN, else given|family|birth date (engine.js backendRecord)."""
    spec = rules.record_id
    person_fields = spec.get("person_fields") or []
    person = "|".join(str(rec.get(n) or "") for n in person_fields)
    if not person.strip("|"):
        person = "|".join(str(rec.get(n) or "") for n in spec.get("fallback_fields") or [])
    digest = hashlib.sha256(f"{serial}|{person}".encode()).hexdigest()
    return f"{spec.get('prefix', 'UPL-')}{digest[: int(spec.get('length', 20))]}"


def check_row(rules: MappingRules, raw: dict, today: dt.date) -> RowResult:
    """raw: {column: cell} as landed. Returns the mapped record (codes, typed values) or the row's issues."""
    errors: list[dict] = []
    warnings: list[dict] = []
    rec: dict[str, Any] = {}
    for f in rules.fields:
        cell = clean_cell(raw.get(f.source_column))
        if is_blank(cell):
            if f.required == "yes":
                errors.append(issue("REQUIRED_FIELD_MISSING", f.name, f"{f.name} is required"))
            continue
        if looks_like_formula(cell, rules.formula_prefixes):
            errors.append(issue("FIELD_VALIDATION_FAILED", f.name, f"{f.name} starts with a formula character; value refused"))
            continue
        if isinstance(cell, str) and rules.masked and rules.masked.search(cell):
            errors.append(issue("MASKED_VALUE", f.name, f"{f.name} looks like a masked value; send the real value or leave it out"))
            continue
        try:
            v = convert(rules, f, cell)
        except Refused as e:
            errors.append(issue("FIELD_VALIDATION_FAILED", f.name, f"{f.name} {e}"))
            continue
        if is_blank(v):
            if f.required == "yes":
                errors.append(issue("REQUIRED_FIELD_MISSING", f.name, f"{f.name} is required"))
            continue
        rec[f.name] = v
        _check_value(rules, f, v, today, errors, warnings)
    errors.extend(check_conditionals(rules, rec))

    key_field = rules.household_key
    serial = str(rec.get(key_field) or "")
    pattern = rules.household.get("key_pattern")
    if serial and pattern and not re.fullmatch(pattern, serial):
        errors.append(issue("FIELD_VALIDATION_FAILED", key_field, f"{key_field} may hold letters, digits and . _ / - only (at most 100)"))
    dup = rules.duplicate
    result = RowResult(record=None, serial=serial[:200], issues=errors, warnings=warnings,
                       primary_key=_key(rec, dup.get("primary") or []), fallback_key=_key(rec, dup.get("fallback") or []))
    if errors:
        return result
    head = rules.household.get("head") or {}
    if head.get("field") and rules.household.get("head_flag_field"):
        rec[rules.household["head_flag_field"]] = str(rec.get(head["field"])) == str(head.get("code"))
    for k, v in rules.constants.items():
        rec.setdefault(k, v)
    rec["internal_record_id"] = record_id(rules, rec, serial)
    result.record = rec
    return result


def content_hash(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()
