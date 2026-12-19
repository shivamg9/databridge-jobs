"""Builds synthetic upload files in the NASSCO template layout (all synthetic people; deterministic).

    python tests/tools/make_test_files.py            # writes tests/data/generated/

  valid_1000.xlsx         1,000 rows, 243 households, every row valid
  valid_5000.xlsx         5,000 rows, 1,215 households, for timings
  planted_errors.xlsx     valid_1000 plus three planted problems, each holding exactly one household:
                            household 10: a bad NIN (5 digits)
                            household 20: one member's row repeated straight after it
                            household 30: no head (the head's relationship changed to Child)
  planted_errors.json     what was planted, for the integration test

The template columns come from the mapping JSON (tests/data/nassco_mapping.json), in order.
"""

from __future__ import annotations

import json
import random
import sys
from pathlib import Path

from openpyxl import Workbook

HERE = Path(__file__).resolve().parent
DATA = HERE.parent / "data"
OUT = DATA / "generated"

GIVEN_F = ["Ngozi", "Halima", "Amina", "Chiamaka", "Funmilayo", "Zainab", "Blessing", "Aisha", "Kemi", "Hauwa"]
GIVEN_M = ["Yusuf", "Emeka", "Ibrahim", "Tunde", "Musa", "Chinedu", "Sani", "Olumide", "Bello", "Ikenna"]
FAMILY = ["Okafor", "Bello", "Adeyemi", "Ibrahim", "Okonkwo", "Abubakar", "Eze", "Ogunleye", "Danjuma", "Nwosu"]
STATES = [("NG-KN", "Kano"), ("NG-LA", "Lagos"), ("NG-KD", "Kaduna"), ("NG-OY", "Oyo"), ("NG-EN", "Enugu")]


def columns() -> list[str]:
    mapping = json.loads((DATA / "nassco_mapping.json").read_text(encoding="utf-8"))
    return [f["source_column"] for f in mapping["fields"] if f.get("fill") == "source" and f.get("source_column")]


def household_sizes(rows: int, households: int) -> list[int]:
    base, extra = divmod(rows, households)
    return [base + (1 if i < extra else 0) for i in range(households)]


def build(rows: int, households: int, seed: int, serial_base: int) -> list[dict]:
    return list(iter_rows(rows, households, seed, serial_base))


def iter_rows(rows: int, households: int, seed: int, serial_base: int):
    """The rows one at a time (constant memory, for the 1,000,000-row benchmark file). Unique NINs and phones,
    complete households: one head, one spouse, the rest children."""
    rnd = random.Random(seed)
    person = 0
    for h, size in enumerate(household_sizes(rows, households)):
        state_id, state_name = STATES[h % len(STATES)]
        family = FAMILY[h % len(FAMILY)]
        hh = {
            "nsr_household_serial": f"SYN-HH-{serial_base + h:07d}", "household_address": f"{h + 1} Market Road",
            "consent_to_share_data": "1", "state_id": state_id, "state_name": state_name,
            "lga_id": f"{state_id}-{h % 40 + 1:02d}", "lga_name": f"Test LGA {h % 40 + 1}", "ward": f"Ward {h % 12 + 1}",
            "community": "Sample Community", "latitude": f"{9 + rnd.random():.4f}", "longitude": f"{7 + rnd.random():.4f}",
            "roof_material": "1", "rooms_occupied": str(1 + h % 5),
        }
        for m in range(size):
            person += 1
            female = (m % 2 == 1) if m < 2 else rnd.random() < 0.5
            rel = "1" if m == 0 else "2" if m == 1 else "3"
            year = 1960 + rnd.randrange(30) if m < 2 else 1995 + rnd.randrange(28)
            row = dict(hh)
            row.update({
                "given_name": (GIVEN_F if female else GIVEN_M)[(person * 7) % 10], "family_name": family,
                "birth_date": f"{year}-{1 + rnd.randrange(12):02d}-{1 + rnd.randrange(28):02d}",
                "gender": "Female" if female else "Male",  # labels: stored as codes
                "phone_number": f"080{serial_base // 1000 % 10}{person:07d}", "marital_status": "1" if m < 2 else "",
                "relationship_to_head": rel, "has_valid_nin": "1", "nin_type": "1", "nin": f"9{serial_base // 100000 % 10}{person:09d}",
            })
            yield row


def write_xlsx(path, cols: list[str], rows: list[dict]) -> None:
    wb = Workbook(write_only=True)
    ws = wb.create_sheet("Records")
    ws.append(cols)
    for r in rows:
        ws.append([r.get(c, "") for c in cols])
    wb.save(path)


def write_csv(path, cols: list[str], rows) -> int:
    """UTF-8 CSV in the template layout, streamed row by row. Returns the number of data rows."""
    import csv

    n = 0
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(cols)
        for r in rows:
            w.writerow([r.get(c, "") for c in cols])
            n += 1
    return n


def planted(rows: list[dict], serial_base: int = 1000000) -> tuple[list[dict], dict]:
    rows = [dict(r) for r in rows]
    serial = lambda i: f"SYN-HH-{serial_base + i:07d}"  # noqa: E731
    by_serial: dict[str, list[int]] = {}
    for i, r in enumerate(rows):
        by_serial.setdefault(r["nsr_household_serial"], []).append(i)
    bad_nin = by_serial[serial(10)][1]
    rows[bad_nin]["nin"] = "12345"
    no_head = by_serial[serial(30)][0]
    rows[no_head]["relationship_to_head"] = "3"
    dup_src = by_serial[serial(20)][2]
    rows.insert(dup_src + 1, dict(rows[dup_src]))
    plan = {"held_households": sorted([serial(10), serial(20), serial(30)]),
            "bad_nin": serial(10), "duplicate": serial(20), "no_head": serial(30), "rows": len(rows), "households": 243}
    return rows, plan


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    cols = columns()
    valid = build(1000, 243, seed=1, serial_base=1000000)
    write_xlsx(OUT / "valid_1000.xlsx", cols, valid)
    write_xlsx(OUT / "valid_5000.xlsx", cols, build(5000, 1215, seed=5, serial_base=5000000))
    bad, plan = planted(valid)
    write_xlsx(OUT / "planted_errors.xlsx", cols, bad)
    (OUT / "planted_errors.json").write_text(json.dumps(plan, indent=1))
    print(f"wrote {OUT}: valid_1000.xlsx, valid_5000.xlsx, planted_errors.xlsx ({len(cols)} columns)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
