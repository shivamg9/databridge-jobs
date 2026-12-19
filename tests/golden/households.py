"""Synthetic canonical households for the golden test: every field of the mapping, filled at random from its type and
code list, with gaps, unknown codes and the household problems the mapper must catch. Seeded, so runs repeat."""

from __future__ import annotations

import json
import random
from pathlib import Path

MAPPING_CONFIG = json.loads((Path(__file__).resolve().parents[1] / "data" / "nassco_mapping.json").read_text(encoding="utf-8"))
NSR = json.loads((Path(__file__).resolve().parents[2] / "connectors" / "nsipa_registry" / "mapping.json").read_text(encoding="utf-8"))
FIELDS = MAPPING_CONFIG["fields"]
CODES = MAPPING_CONFIG["code_lists"]
SECTORS = [(e["sector_code"], e["target"]) for e in NSR["members"] if e["transform"] == "subsector_label"]
SKIP = {"internal_record_id", "nsr_household_serial", "member_count", "is_household_head", "relationship_to_head",
        "consent_to_share_data", "synthetic", "work_sector", "work_subsector", "household_name"}


def _value(rnd: random.Random, f: dict):
    t, cl = f["type"], f.get("code_list")
    codes = [c["code"] for c in CODES.get(cl, [])] if cl else []
    if t == "enum":
        if codes and rnd.random() < 0.95:
            return rnd.choice(codes)
        return str(rnd.randint(70, 99))  # a code with no label or no registry equivalent
    if t == "enum_multi":
        return rnd.sample(codes, k=rnd.randint(1, min(3, len(codes)))) if codes else []
    if t == "boolean":
        return rnd.random() < 0.5
    if t == "integer":
        return rnd.choice([0, 0, 1, 2, 3, 5, 12])
    if t == "decimal":
        return round(rnd.uniform(-10, 40), rnd.choice([1, 4, 6]))
    if t == "date":
        return f"{rnd.randint(1940, 2024)}-{rnd.randint(1, 12):02d}-{rnd.randint(1, 28):02d}"
    if t == "json":
        return {"source": "golden", "n": rnd.randint(1, 9)}
    return rnd.choice(["Ama", "Bello Street 4", "Kano", "x", "Ìbàdàn", "O'Neil", "N/A", "Zainab Ọlá"]) + str(rnd.randint(1, 99))


def household(rnd: random.Random, h: int, size: int, *, gaps: float = 0.3) -> list[dict]:
    serial = f"GLD-HH-{h:05d}"
    shared = {}
    for f in FIELDS:
        if f["object"] == "Household" and f["name"] not in SKIP and rnd.random() > gaps:
            shared[f["name"]] = _value(rnd, f)
    if "latitude" in shared and rnd.random() < 0.2:
        shared.pop("longitude", None)  # one-sided GPS: neither is sent
    records = []
    for m in range(size):
        r = {"internal_record_id": f"UPL-{rnd.getrandbits(80):020x}", "nsr_household_serial": serial,
             "member_count": size, "consent_to_share_data": True, "is_household_head": m == 0,
             "relationship_to_head": "1" if m == 0 else rnd.choice([c["code"] for c in CODES["relationship"] if c["code"] != "1"])}
        for f in FIELDS:
            if f["object"] == "Individual" and f["name"] not in SKIP and rnd.random() > gaps:
                r[f["name"]] = _value(rnd, f)
        if rnd.random() < 0.7:
            code, target = rnd.choice(SECTORS)
            r["work_sector"] = code
            sub = [c["code"] for c in CODES.get(f"labor_{target}", [])]
            r["work_subsector"] = rnd.choice(sub) if sub and rnd.random() < 0.9 else "999"
        r.update(shared)
        records.append(r)
    return records


def edge_cases(rnd: random.Random) -> list[list[dict]]:
    """Households the mapper must refuse or warn about."""
    out = []

    def base(h, size=2):
        return household(rnd, h, size, gaps=0.5)

    no_head = base(90001); [r.update(is_household_head=False, relationship_to_head="3") for r in no_head]; out.append(no_head)
    two = base(90002); two[1].update(is_household_head=True, relationship_to_head="1"); out.append(two)
    conflict = base(90003); conflict[1]["is_household_head"] = None; out.append(conflict)
    dup = base(90004); dup[1]["nin"] = dup[0].get("nin") or "12345678901"; dup[0]["nin"] = dup[1]["nin"]; out.append(dup)
    count = base(90005); [r.update(member_count=7) for r in count]; out.append(count)
    hhc = base(90006); hhc[0]["household_address"], hhc[1]["household_address"] = "A road", "B road"; out.append(hhc)
    consent = base(90007); consent[1]["consent_to_share_data"] = False; out.append(consent)
    missing = base(90008); missing[0].pop("consent_to_share_data"); out.append(missing)
    synth = base(90009); synth[0]["synthetic"] = True; out.append(synth)
    allsynth = base(90010); [r.update(synthetic=True) for r in allsynth]; out.append(allsynth)
    big = household(rnd, 90011, 6, gaps=0.9); out.append(big)  # over max_members in the test
    str_count = base(90012); [r.update(member_count="2") for r in str_count]; out.append(str_count)
    nothing = household(rnd, 90013, 1, gaps=1.0); out.append(nothing)  # only the required keys
    return out


def golden_set(seed: int = 20261218, households: int = 120) -> list[tuple[str, list[dict]]]:
    rnd = random.Random(seed)
    hh = [household(rnd, h, rnd.choice([1, 2, 3, 4, 6])) for h in range(households)]
    hh += edge_cases(rnd)
    return [(records[0]["nsr_household_serial"], records) for records in hh]
