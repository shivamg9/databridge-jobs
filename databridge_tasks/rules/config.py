"""The mapping JSON from the backend, read once per task into lookups the rules use.

Everything a rule checks comes from here: field types, required flags, code lists, regexes, ranges, conditional rules,
the duplicate key and the household rules. The rules themselves hold no field names.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any


def label_key(value: Any) -> str:
    """How a code-list label is compared: curly apostrophes made straight, spaces collapsed, case ignored."""
    s = str(value).replace("‘", "'").replace("’", "'")
    return re.sub(r"\s+", " ", s).strip().lower()


@dataclass(frozen=True)
class FieldRule:
    name: str
    type: str  # string, enum, enum_multi, boolean, integer, decimal, date
    source_column: str
    required: str  # yes, no, conditional
    code_lists: tuple[str, ...] = ()
    regex: re.Pattern | None = None
    range: tuple[float, float] | None = None
    warn_range: tuple[float, float] | None = None
    max_length: int | None = None
    not_future: bool = False
    max_age_years: int | None = None
    transform: str | None = None
    object: str = ""


@dataclass
class CodeList:
    codes: dict[str, str]  # code -> code (exact match)
    labels: dict[str, str]  # label_key(label) -> code
    lower_codes: dict[str, str]  # code.lower() -> code (case-insensitive code match)

    def to_code(self, value: str, case_sensitive: bool) -> str | None:
        if value in self.codes:
            return value
        if not case_sensitive and value.lower() in self.lower_codes:
            return self.lower_codes[value.lower()]
        return self.labels.get(label_key(value))


@dataclass
class MappingRules:
    raw: dict
    fields: list[FieldRule]
    code_lists: dict[str, CodeList]
    case_sensitive: bool
    accept_labels: bool
    true_values: frozenset[str]
    false_values: frozenset[str]
    formula_prefixes: tuple[str, ...]
    separators: re.Pattern
    masked: re.Pattern | None
    date_formats: tuple[str, ...]
    transforms: dict[str, dict]
    constants: dict[str, Any]
    conditional_rules: list[dict]
    duplicate: dict
    household: dict
    record_id: dict
    by_column: dict[str, FieldRule] = field(default_factory=dict)
    by_name: dict[str, FieldRule] = field(default_factory=dict)

    @property
    def columns(self) -> list[str]:
        return [f.source_column for f in self.fields]

    @property
    def household_key(self) -> str:
        return self.household["key_field"]


def _pair(v: Any) -> tuple[float, float] | None:
    return (float(v[0]), float(v[1])) if v else None


def load_rules(mapping: dict) -> MappingRules:
    """mapping: the published mapping config (the JSON the backend serves at /internal/v1/sources/<code>/mapping/)."""
    lists: dict[str, CodeList] = {}
    for name, entries in (mapping.get("code_lists") or {}).items():
        codes = {str(e["code"]): str(e["code"]) for e in entries}
        lists[name] = CodeList(
            codes=codes,
            labels={label_key(e["label"]): str(e["code"]) for e in entries if e.get("label") is not None},
            lower_codes={c.lower(): c for c in codes},
        )
    fields: list[FieldRule] = []
    for f in mapping["fields"]:
        if f.get("fill") != "source" or not f.get("source_column"):
            continue
        names = tuple(f.get("code_lists_any") or ([f["code_list"]] if f.get("code_list") in lists else []))
        fields.append(FieldRule(
            name=f["name"], type=f.get("type") or "string", source_column=f["source_column"],
            required=(f.get("required") or "no").lower(), code_lists=names,
            regex=re.compile(f["regex"]) if f.get("regex") else None,
            range=_pair(f.get("range")), warn_range=_pair(f.get("warn_range")),
            max_length=f.get("max_length"), not_future=bool(f.get("not_future")),
            max_age_years=f.get("max_age_years"), transform=f.get("transform"), object=f.get("object") or "",
        ))
    match = mapping.get("code_list_match") or {}
    bools = mapping.get("boolean_values") or {}
    seps = mapping.get("multi_value_separators") or [";", "|"]
    rules = MappingRules(
        raw=mapping, fields=fields, code_lists=lists,
        case_sensitive=bool(match.get("case_sensitive", False)),
        accept_labels="label" in (match.get("accept") or ["code", "label"]),
        true_values=frozenset(str(v).lower() for v in bools.get("true", [])),
        false_values=frozenset(str(v).lower() for v in bools.get("false", [])),
        formula_prefixes=tuple(mapping.get("formula_prefixes") or ()),
        separators=re.compile("|".join(re.escape(s) for s in seps)),
        masked=re.compile(mapping["masked_value_pattern"]) if mapping.get("masked_value_pattern") else None,
        date_formats=tuple(mapping.get("date_formats") or ["%Y-%m-%d"]),
        transforms=mapping.get("transforms") or {},
        constants=mapping.get("constants") or {},
        conditional_rules=mapping.get("conditional_rules") or [],
        duplicate=mapping.get("duplicate_key") or {},
        household=mapping.get("household") or {},
        record_id=mapping.get("record_id") or {},
    )
    if not rules.accept_labels:
        for cl in lists.values():
            cl.labels = {}
    rules.by_column = {f.source_column: f for f in fields}
    rules.by_name = {f.name: f for f in fields}
    return rules
