"""One NSIPA Registry household object from the staged member records that share a household serial.

Every target key comes from mapping.json (the field mapping agreed for the NSIPA Registry intake form); this module
only interprets its transforms. Nothing is invented: a value is sent only when DataBridge holds it, and absent values
are reported as warnings, never defaulted. The rules, checks, warning texts and key order are the same as the
cct-databridge mapper, so the messages are identical (tests/golden checks this field by field).

The canonical schema (which fields are household-level, the code lists and their labels) comes from the batch's
mapping configuration, which is derived from the same build sheet.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from .jsvalues import UNDEFINED, is_number, js_json, js_string, sort_js, stable, stable_hash, strict_equal

MAPPING = json.loads((Path(__file__).parent / "mapping.json").read_text(encoding="utf-8"))
SOCIAL_FIELDS = ["member_cooperative", "member_religious_group", "member_business_group", "member_age_group", "member_other_group"]


def has(v) -> bool:
    if v is None or v is UNDEFINED:
        return False
    if isinstance(v, str) and v.strip() == "":
        return False
    if isinstance(v, list) and not v:
        return False
    return True


def yes_no(v):
    return "YES" if v is True else "NO" if v is False else UNDEFINED


def is_integer(v) -> bool:
    """Number.isInteger(v)."""
    return is_number(v) and (isinstance(v, int) or float(v).is_integer())


def _js_positive(n) -> bool:
    """n > 0 with JavaScript's number conversion (true is 1, "3" is 3)."""
    if isinstance(n, bool):
        return n
    if is_number(n):
        return n > 0
    try:
        return float(str(n).strip() or "0") > 0
    except ValueError:
        return False


def age_at(birth: str, now_ms: int):
    """Completed years between birth (YYYY-MM-DD) and the message time."""
    y, m, d = (int(x) for x in birth.split("-")[:3])
    t = datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc)
    age = t.year - y
    if t.month < m or (t.month == m and t.day < d):
        age -= 1
    return age if age >= 0 else UNDEFINED


class Schema:
    """The parts of the canonical schema the mapper needs, from a mapping configuration."""

    def __init__(self, config: dict):
        self.fields = {f["name"]: f for f in config.get("fields", [])}
        self.household_fields = [f["name"] for f in config.get("fields", []) if f.get("object") == "Household"]
        self.asset_fields = [f["name"] for f in config.get("fields", []) if f["name"].startswith("asset_")]
        self.code_lists = config.get("code_lists", {})

    def code_list_of(self, name: str):
        return (self.fields.get(name) or {}).get("code_list")


@dataclass
class Context:
    now: int
    warnings: list = field(default_factory=list)

    def warn(self, code, field_, message):
        w = {"code": code, "field": field_, "message": message}
        if w not in self.warnings:
            self.warnings.append(w)


@dataclass
class Household:
    household_serial: str
    status: str
    errors: list
    warnings: list
    record_ids: list
    message: dict | None
    content_hash: str | None
    synthetic: object


def _label_of(schema: Schema, list_name, code, entry, ctx: Context):
    found = next((c for c in schema.code_lists.get(list_name) or [] if c.get("code") == js_string(code)), None)
    if found is None:
        ctx.warn("VALUE_NOT_SENT", entry["target"], f"code {js_string(code)} has no label in code list {js_string(list_name)} and is not sent")
        return UNDEFINED
    return found["label"]


def _any_of(rec: dict, names: list[str], test):
    vals = [rec.get(n, UNDEFINED) for n in names]
    if any(has(v) and test(v) for v in vals):
        return "YES"
    return "NO" if all(has(v) for v in vals) else UNDEFINED


def _value_for(schema: Schema, entry: dict, rec: dict, ctx: Context):
    src = entry.get("source")
    v = rec.get(src, UNDEFINED) if src and "*" not in src else UNDEFINED
    t = entry["transform"]
    if t == "none":
        return UNDEFINED
    if t == "copy":
        return v if has(v) else UNDEFINED
    if t == "code":
        return js_string(v) if has(v) else UNDEFINED
    if t == "yes_no":
        return yes_no(v)
    if t == "code_map":
        if not has(v):
            return UNDEFINED
        out = entry["values"].get(js_string(v), UNDEFINED)
        if out is not UNDEFINED:
            return out
        if entry.get("fallback"):
            ctx.warn("VALUE_GENERALISED", entry["target"],
                     f"code {js_string(v)} has no NSIPA Registry equivalent and is sent as {js_string(entry['fallback'])}")
            return entry["fallback"]
        ctx.warn("VALUE_NOT_SENT", entry["target"], f"code {js_string(v)} has no NSIPA Registry equivalent and is not sent")
        return UNDEFINED
    if t == "code_label":
        return _label_of(schema, schema.code_list_of(src), v, entry, ctx) if has(v) else UNDEFINED
    if t == "multi_labels":
        if not has(v):
            return UNDEFINED
        labels = [x for x in (_label_of(schema, schema.code_list_of(src), c, entry, ctx) for c in v) if has(x)]
        return ", ".join(labels) if labels else UNDEFINED
    if t == "multi_codes":
        return " ".join(js_string(x) for x in v) if has(v) else UNDEFINED
    if t == "count_flag":
        return ("YES" if v > 0 else "NO") if is_integer(v) else UNDEFINED
    if t == "count_num":
        return js_string(v) if is_integer(v) else UNDEFINED
    if t == "assets_any":
        return _any_of(rec, schema.asset_fields, _js_positive)
    if t == "crops_any":
        return "YES" if has(rec.get("crops_grown", UNDEFINED)) or has(rec.get("crops_other_specify", UNDEFINED)) else UNDEFINED
    if t == "crop_flag":
        crops = rec.get("crops_grown", UNDEFINED)
        return ("YES" if any(strict_equal(c, entry["crop_code"]) for c in crops) else "NO") if has(crops) else UNDEFINED
    if t == "other_crop_flag":
        if has(rec.get("crops_other_specify", UNDEFINED)):
            return "YES"
        return "NO" if has(rec.get("crops_grown", UNDEFINED)) else UNDEFINED
    if t == "birth_year":
        return int(v[0:4]) if has(v) else UNDEFINED
    if t == "birth_month":
        return int(v[5:7]) if has(v) else UNDEFINED
    if t == "birth_day":
        return int(v[8:10]) if has(v) else UNDEFINED
    if t == "age":
        return age_at(v, ctx.now) if has(v) else UNDEFINED
    if t == "subsector":
        return js_string(v) if has(v) and js_string(rec.get("work_sector", UNDEFINED)) == entry["sector_code"] else UNDEFINED
    if t == "subsector_label":
        if has(v) and js_string(rec.get("work_sector", UNDEFINED)) == entry["sector_code"]:
            return _label_of(schema, f"labor_{entry['target']}", v, entry, ctx)
        return UNDEFINED
    if t == "social_any":
        return _any_of(rec, SOCIAL_FIELDS, lambda b: b is True)
    if t == "gps_components":
        return UNDEFINED  # three keys, handled in _map_entries
    raise ValueError(f"Unknown transform {t} for {entry['target']}")


def _map_entries(schema: Schema, entries: list[dict], rec: dict, ctx: Context, out: dict) -> dict:
    for entry in entries:
        if entry["transform"] == "gps_components":
            lat, lon = rec.get("latitude", UNDEFINED), rec.get("longitude", UNDEFINED)
            if has(lat) and has(lon):
                out["latitude"], out["longitude"] = lat, lon
                if has(rec.get("accuracy_m", UNDEFINED)):
                    out["accuracy_m"] = rec["accuracy_m"]
            elif has(lat) or has(lon):
                ctx.warn("VALUE_NOT_SENT", "gps", "only one of latitude and longitude is present; neither is sent")
            continue
        v = _value_for(schema, entry, rec, ctx)
        if v is not UNDEFINED:
            out[entry["target"]] = v
    return out


def is_head(r: dict) -> bool:
    return r.get("is_household_head") is True or js_string(r.get("relationship_to_head", UNDEFINED)) == "1"


def build_household(schema: Schema, serial: str, records: list[dict], *, now_ms: int, max_members: int | None = None,
                    allow_synthetic: bool | None = None) -> Household:
    errors: list[dict] = []
    ctx = Context(now=now_ms)

    def err(code, field_, message):
        errors.append({"code": code, "field": field_, "message": message})

    record_ids = sort_js([r.get("internal_record_id") for r in records])
    if not records:
        return Household(serial, "VALIDATION_FAILED", [{"code": "HOUSEHOLD_NOT_FOUND", "field": "nsr_household_serial",
                                                        "message": "No records have this household serial"}],
                         ctx.warnings, record_ids, None, None, None)

    # Head first, then by record ID, so the same records always give the same message.
    heads = [r for r in records if is_head(r)]
    ordered = sorted(records, key=lambda r: (not is_head(r), r["internal_record_id"]))
    if not heads:
        err("NO_HEAD", "relationship_to_head", "No member is marked as household head")
    if len(heads) > 1:
        err("MULTIPLE_HEADS", "relationship_to_head", f"{len(heads)} members are marked as household head")
    for r in records:
        if "is_household_head" in r and has(r.get("relationship_to_head", UNDEFINED)) and \
                r["is_household_head"] is not (js_string(r["relationship_to_head"]) == "1"):
            err("HEAD_CONFLICT", "is_household_head",
                f"Record {js_string(r.get('internal_record_id'))}: is_household_head and relationship_to_head disagree")
    if max_members and len(records) > max_members:
        err("TOO_MANY_MEMBERS", "household_members", f"{len(records)} members; the configured limit is {max_members}")

    # Consent is never assumed: every member record must say true.
    if any(r.get("consent_to_share_data", UNDEFINED) is False for r in records):
        err("CONSENT_NOT_GIVEN", "consent_to_share_data", "At least one member record says consent was not given")
    elif any(r.get("consent_to_share_data", UNDEFINED) is not True for r in records):
        err("CONSENT_MISSING", "consent_to_share_data", "At least one member record has no consent value")

    synth = []
    for r in records:
        s = r.get("synthetic", UNDEFINED)
        if not any(s is x or (s == x and type(s) is type(x)) for x in synth):
            synth.append(s)
    if len(synth) > 1:
        err("MIXED_SYNTHETIC", "synthetic", "The household mixes synthetic and real records")
    synthetic = synth[0] if len(synth) == 1 else None
    if synthetic is True and allow_synthetic is False:
        err("SYNTHETIC_NOT_ALLOWED", "synthetic",
            "Synthetic records cannot be sent to NSIPA Registry unless NSIPA_REGISTRY_ALLOW_SYNTHETIC=true")

    # Household-level fields: one value per household. Different values across members block the household.
    hh: dict = {}
    for name in schema.household_fields:
        if name == "consent_to_share_data":
            continue
        vals = [r[name] for r in ordered if has(r.get(name, UNDEFINED))]
        if not vals:
            continue
        if len({stable(v) for v in vals}) > 1:
            err("HOUSEHOLD_FIELD_CONFLICT", name, "Members of this household have different values")
        hh[name] = vals[0]
    hh["internal_record_id"] = ordered[0].get("internal_record_id")
    hh["consent_to_share_data"] = UNDEFINED if any(e["code"].startswith("CONSENT_") for e in errors) else True

    member_count = hh.get("member_count", UNDEFINED)
    if not has(member_count):
        err("MEMBER_COUNT_MISSING", "member_count", "member_count is required")
    elif not strict_equal(member_count, len(records)):
        err("MEMBER_COUNT_MISMATCH", "member_count",
            f"member_count is {js_string(member_count)} but {len(records)} member records were found")

    seen: dict[str, str] = {}
    for r in ordered:
        keys = []
        if has(r.get("nin", UNDEFINED)):
            keys.append(f"nin:{js_string(r['nin'])}")
        if has(r.get("given_name", UNDEFINED)) and has(r.get("family_name", UNDEFINED)) and has(r.get("birth_date", UNDEFINED)):
            keys.append(f"person:{r['given_name'].lower()}|{r['family_name'].lower()}|{r['birth_date']}")
        for k in keys:
            if k in seen:
                err("DUPLICATE_MEMBER", "nin" if k.startswith("nin") else "given_name",
                    f"Records {js_string(seen[k])} and {js_string(r.get('internal_record_id'))} look like the same person")
            else:
                seen[k] = r.get("internal_record_id")

    message = _map_entries(schema, MAPPING["household"], hh, ctx, {})
    message["household_members"] = [_map_entries(schema, MAPPING["members"], r, ctx, {}) for r in ordered]

    # Where the registry fills a default for an absent key, say so. Crops are reported once for the section.
    for e in MAPPING["household"]:
        default = e.get("spec_default", UNDEFINED)
        if default is None or default == "" or e.get("section") == "household_crops_grown" or e["target"] == "consent":
            continue
        key = "latitude" if e["transform"] == "gps_components" else e["target"]
        if key not in message:
            ctx.warn("NSR_DEFAULT_APPLIES", e["target"], f"not sent; NSIPA Registry will record {js_json(default)}")
    if "hh_crops_options" not in message:
        ctx.warn("NSR_DEFAULT_APPLIES", "household_crops_grown", 'no crop data; NSIPA Registry will record "NO" for every crop')
    review = [e["target"] for e in [*MAPPING["household"], *MAPPING["members"]]
              if e.get("classification") == "REVIEW_REQUIRED" and e["transform"] != "none"]
    review = [t for t in review if t in message or any(t in m for m in message["household_members"])]
    if review:
        ctx.warn("VALUE_FORMAT_UNCONFIRMED", None,
                 f"sent in a format the NSIPA Registry team has not confirmed: {', '.join(review)}")

    return Household(
        household_serial=serial, status="VALIDATION_FAILED" if errors else "READY", errors=errors,
        warnings=ctx.warnings, record_ids=record_ids, message=message,
        # Hash of the source records, not the message (the age changes with the date). Same records, same hash.
        content_hash=stable_hash(ordered), synthetic=None if synthetic is UNDEFINED else synthetic,
    )
