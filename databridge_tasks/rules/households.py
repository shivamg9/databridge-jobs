"""Duplicates within one file, and whole households. Pure functions over the results of check_row.

Duplicates (mapping duplicate_key): a row whose primary key (the NIN) was seen in an earlier row repeats it; a row with
no primary key repeats an earlier row with the same fallback key (name, birth date, household). The first row is kept.
Never compared with earlier batches or loaded records.

Households (mapping household): one failed or repeated member holds the whole household. A complete household needs
exactly one head, consent on every member, and one value per household-level field (cct-databridge
server/integrations/nsr/household-mapper.js). member_count and the household name come from the complete household.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from .config import MappingRules
from .row import is_blank, issue

VALID, FAILED, DUPLICATE, HELD = "VALID", "FAILED", "DUPLICATE", "HELD"


@dataclass
class KeyRow:
    row_no: int
    serial: str
    status: str
    primary_key: str | None
    fallback_key: str | None


@dataclass
class Repeat:
    row_no: int
    of_row: int
    field: str
    reason: str


def find_duplicates(rules: MappingRules, rows: Iterable[KeyRow]) -> list[Repeat]:
    """rows in row order. Only rows that passed their own checks take part (a failed row is already rejected)."""
    dup = rules.duplicate
    primary = dup.get("primary") or []
    fallback = dup.get("fallback") or []
    primary_label = dup.get("primary_label") or " + ".join(primary)
    fallback_label = dup.get("fallback_label") or ", ".join(fallback)
    seen_primary: dict[str, int] = {}
    seen_fallback: dict[str, int] = {}
    out: list[Repeat] = []
    for r in rows:
        if r.status != VALID:
            continue
        if r.primary_key is not None:
            first = seen_primary.get(r.primary_key)
            if first is not None:
                out.append(Repeat(r.row_no, first, primary[0], f"Same {primary_label} as row {first}"))
                continue
            seen_primary[r.primary_key] = r.row_no
            if r.fallback_key is not None:
                seen_fallback.setdefault(r.fallback_key, r.row_no)
            continue
        if r.fallback_key is not None:
            first = seen_fallback.get(r.fallback_key)
            if first is not None:
                out.append(Repeat(r.row_no, first, fallback[0], f"Same {fallback_label} as row {first}"))
                continue
            seen_fallback[r.fallback_key] = r.row_no
    return out


def holds_household_on_repeat(rules: MappingRules) -> bool:
    return (rules.duplicate.get("on_repeat") or "hold_household") == "hold_household"


@dataclass
class HouseholdResult:
    serial: str
    ok: bool
    issues: list[dict]
    members: list[dict]  # records with member_count, household name and head flag filled in
    name: str


def check_household(rules: MappingRules, serial: str, records: list[dict]) -> HouseholdResult:
    """records: the valid member records of one household whose rows all passed (no failed or repeated row)."""
    hh = rules.household
    problems: list[dict] = []
    head = hh.get("head") or {}
    head_field, head_code = head.get("field"), str(head.get("code"))
    heads = [r for r in records if head_field and str(r.get(head_field)) == head_code]
    flag = hh.get("head_flag_field")
    if head_field:
        if not heads:
            problems.append(issue("NO_HEAD", head_field, "No member is marked as household head"))
        elif head.get("exactly_one", True) and len(heads) > 1:
            problems.append(issue("MULTIPLE_HEADS", head_field, f"{len(heads)} members are marked as household head"))
    max_members = hh.get("max_members")
    if max_members and len(records) > int(max_members):
        problems.append(issue("TOO_MANY_MEMBERS", hh["key_field"], f"{len(records)} members; the configured limit is {max_members}"))
    consent = hh.get("consent_field")
    if consent:
        if any(r.get(consent) is False for r in records):
            problems.append(issue("CONSENT_NOT_GIVEN", consent, "At least one member record says consent was not given"))
        elif any(r.get(consent) is not True for r in records):
            problems.append(issue("CONSENT_MISSING", consent, "At least one member record has no consent value"))
    obj = hh.get("same_value_object")
    if obj:
        for f in rules.fields:
            if f.object != obj or f.name in (hh["key_field"], consent):
                continue
            values = {repr(r[f.name]) for r in records if not is_blank(r.get(f.name))}
            if len(values) > 1:
                problems.append(issue("HOUSEHOLD_FIELD_CONFLICT", f.name, f"Members of this household have different values for {f.name}"))
    name = ""
    if heads:
        name = " ".join(str(heads[0][n]) for n in hh.get("name_from") or [] if not is_blank(heads[0].get(n)))
    if problems:
        return HouseholdResult(serial, False, problems, records, name)
    count_field, name_field = hh.get("member_count_field"), hh.get("name_field")
    members = []
    for r in records:
        m = dict(r)
        if count_field:
            m[count_field] = len(records)
        if name_field and name:
            m[name_field] = name
        if flag and head_field:
            m[flag] = str(r.get(head_field)) == head_code
        members.append(m)
    return HouseholdResult(serial, True, [], members, name)
