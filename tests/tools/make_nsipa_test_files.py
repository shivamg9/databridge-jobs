"""Fresh synthetic households for the NSIPA Registry TEST run, in the layout of upload_dataset_1000_records.xlsx.

    python -m tests.tools.make_nsipa_test_files                 # writes tests/data/nsipa/
    python -m tests.tools.make_nsipa_test_files --check FILE... # also checks no identifier appears in those files
    python -m tests.tools.make_nsipa_test_files --seed N --out DIR --check FILE...
                                                                # a new pair (e.g. for a new environment's smoke
                                                                # test) without touching the committed files

Each household takes the structure of a household in the 1,000-record file (who lives there, the code-list labels,
Yes / No answers, assets, dwelling, education, health) and gets new identifiers everywhere a person or a household
could be recognised: serial (HH-7#####, a range the 1,000-record file does not use), address, GPS position, names
(given, family, additional, and the NIN and account names that follow them), NIN (99 + 9 digits), BVN (22 + 9
digits), account number (10 digits), mobile number (same network prefix, new digits), email, NIN tracking number.
Birth dates move by up to 60 days without changing anyone's age in years, so every age-based rule gives the same
answer. Labels, not codes, as in the source. Deterministic for a given seed.

  nsipa_test_1_household.xlsx     1 household
  nsipa_test_10_households.xlsx   10 households (none shared with the file above)

No identifier is shared with the source file, with each other, or with any file passed to --check (CSV or XLSX).
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import random
import re
import string
import sys
from collections import OrderedDict
from pathlib import Path

import openpyxl

HERE = Path(__file__).resolve().parent
DATA = HERE.parent / "data"
SOURCE = DATA / "upload_dataset_1000_records.xlsx"
OUT = DATA / "nsipa"
SERIAL_RANGE = (700000, 799999)
IDS = ("nsr_household_serial", "nin", "bvn", "account_number", "phone_number", "email", "nin_tracking_number")
FILES = (("nsipa_test_1_household.xlsx", 1), ("nsipa_test_10_households.xlsx", 10))


def _read(path: Path) -> tuple[list[str], list[list]]:
    ws = openpyxl.load_workbook(path, read_only=True)["Upload"]
    rows = [list(r) for r in ws.iter_rows(values_only=True)]
    return [str(c) for c in rows[0]], rows[1:]


def _age(born: dt.date, on: dt.date) -> int:
    return on.year - born.year - ((on.month, on.day) < (born.month, born.day))


class Fresh:
    """New values, never one already used (in the source, in this run, or in the files to avoid)."""

    def __init__(self, rnd: random.Random, used: dict[str, set]):
        self.rnd, self.used = rnd, used

    def take(self, kind: str, make) -> str:
        for _ in range(10000):
            v = make()
            if v not in self.used.setdefault(kind, set()):
                self.used[kind].add(v)
                return v
        raise RuntimeError(f"no fresh {kind}")

    def digits(self, n: int) -> str:
        return "".join(self.rnd.choice(string.digits) for _ in range(n))


def generate(seed: int, avoid: dict[str, set], today: dt.date) -> list[tuple[str, int, list[list]]]:
    header, rows = _read(SOURCE)
    ix = {c: i for i, c in enumerate(header)}
    households: OrderedDict[str, list[list]] = OrderedDict()
    for r in rows:
        households.setdefault(r[ix["nsr_household_serial"]], []).append(r)

    used = {k: set(v) for k, v in avoid.items()}
    for r in rows:  # never reuse a source identifier
        for k in IDS:
            if r[ix[k]] is not None:
                used.setdefault(k, set()).add(str(r[ix[k]]))
    used.setdefault("address", set()).update(r[ix["household_address"]] for r in rows)
    used.setdefault("gps", set()).update((r[ix["latitude"]], r[ix["longitude"]]) for r in rows)
    rnd = random.Random(seed)
    fresh = Fresh(rnd, used)

    given = {"Male": sorted({r[ix["given_name"]] for r in rows if r[ix["gender"]] == "Male"}),
             "Female": sorted({r[ix["given_name"]] for r in rows if r[ix["gender"]] == "Female"})}
    family = sorted({r[ix["family_name"]] for r in rows})
    streets = sorted({re.sub(r"^\d+\s+", "", r[ix["household_address"]].split(",")[0]) for r in rows})
    heads_named = {(r[ix["given_name"]], r[ix["family_name"]]) for r in rows if r[ix["relationship_to_head"]] == "Head"}

    # Templates: spread over the file, a mix of household sizes, never the same template twice.
    serials = list(households)
    rnd.shuffle(serials)
    wanted = sum(n for _, n in FILES)
    templates = sorted(serials[:wanted], key=lambda s: len(households[s]))
    order = [templates[len(templates) // 2]] + [s for s in serials[:wanted] if s != templates[len(templates) // 2]]

    out, k = [], 0
    for name, n in FILES:
        chosen = order[k:k + n]
        k += n
        new_rows = []
        for t in chosen:
            new_rows.extend(_household(households[t], ix, fresh, given, family, streets, heads_named, today))
        out.append((name, n, new_rows))
    return out


def _household(members, ix, fresh: Fresh, given, family, streets, heads_named, today):
    rnd = fresh.rnd
    head = next((m for m in members if m[ix["relationship_to_head"]] == "Head"), members[0])
    old_family = head[ix["family_name"]]
    new_family = rnd.choice([f for f in family if f != old_family])
    serial = fresh.take("nsr_household_serial", lambda: f"HH-{rnd.randint(*SERIAL_RANGE)}")
    _, ward, lga = (head[ix["household_address"]].split(", ") + ["", ""])[:3]
    address = fresh.take("address", lambda: f"{rnd.randint(1, 250)} {rnd.choice(streets)}, {ward}, {lga}")
    lat0, lon0 = head[ix["latitude"]], head[ix["longitude"]]
    gps = fresh.take("gps", lambda: (round(lat0 + rnd.uniform(-0.02, 0.02), 4), round(lon0 + rnd.uniform(-0.02, 0.02), 5)))
    names_here: set[str] = set()
    out = []
    for m in members:
        r = list(m)
        gender = r[ix["gender"]] if r[ix["gender"]] in given else "Male"
        is_head = m is head
        r[ix["nsr_household_serial"]], r[ix["household_address"]] = serial, address
        r[ix["latitude"]], r[ix["longitude"]] = gps

        def pick_given():
            return rnd.choice([g for g in given[gender] if g not in names_here])

        g = pick_given()
        while is_head and (g, new_family) in heads_named:
            g = pick_given()
        names_here.add(g)
        fam = new_family if m[ix["family_name"]] == old_family else rnd.choice([f for f in family if f not in (old_family, new_family)])
        extra = None
        if m[ix["additional_name"]] is not None:
            extra = pick_given()
            names_here.add(extra)
        mirror = {"nin_surname": (m[ix["family_name"]], fam), "nin_firstname": (m[ix["given_name"]], g),
                  "nin_othername": (m[ix["additional_name"]], extra)}
        for col, (old, new) in mirror.items():
            if r[ix[col]] is not None:
                r[ix[col]] = new if r[ix[col]] == old else r[ix[col]]
        r[ix["given_name"]], r[ix["family_name"]], r[ix["additional_name"]] = g, fam, extra
        if r[ix["account_name"]] is not None:
            r[ix["account_name"]] = f"{g} {fam}"
        if r[ix["email"]] is not None:
            domain = str(m[ix["email"]]).split("@", 1)[1]
            r[ix["email"]] = fresh.take("email", lambda: f"{g.lower()}.{fam.lower()}{rnd.randint(100, 999)}@{domain}")
        if r[ix["phone_number"]] is not None:
            prefix = str(m[ix["phone_number"]])[:4]
            r[ix["phone_number"]] = fresh.take("phone_number", lambda: prefix + fresh.digits(7))
        if r[ix["nin"]] is not None:
            r[ix["nin"]] = fresh.take("nin", lambda: "99" + fresh.digits(9))
        if r[ix["bvn"]] is not None:
            r[ix["bvn"]] = fresh.take("bvn", lambda: "22" + fresh.digits(9))
        if r[ix["account_number"]] is not None:
            first = str(m[ix["account_number"]])[0]
            r[ix["account_number"]] = fresh.take("account_number", lambda: first + fresh.digits(9))
        if r[ix["nin_tracking_number"]] is not None:
            letters = string.ascii_uppercase
            r[ix["nin_tracking_number"]] = fresh.take("nin_tracking_number", lambda: (
                "".join(rnd.choice(letters) for _ in range(3)) + fresh.digits(6)
                + "".join(rnd.choice(letters + string.digits) for _ in range(6))))
        if r[ix["birth_date"]]:
            born = dt.date.fromisoformat(str(r[ix["birth_date"]])[:10])
            for _ in range(100):
                moved = born + dt.timedelta(days=rnd.randint(-60, 60))
                if moved != born and all(_age(moved, d) == _age(born, d) for d in (today, today + dt.timedelta(days=30))):
                    r[ix["birth_date"]] = moved.isoformat()
                    break
        out.append(r)
    return out


def write(name: str, households: int, rows: list[list], out: Path = OUT) -> Path:
    wb = openpyxl.load_workbook(SOURCE)
    ws = wb["Upload"]
    ws.delete_rows(2, ws.max_row)
    for r in rows:
        ws.append(r)
    readme = wb["Read me"]
    for row in readme.iter_rows():
        for cell in row:
            if isinstance(cell.value, str) and cell.value.startswith("CCT DataBridge - upload dataset"):
                cell.value = "CCT DataBridge - NSIPA Registry TEST households (synthetic test data, fresh identifiers)"
            elif isinstance(cell.value, str) and re.match(r"^\d+ member rows in \d+ households", cell.value):
                cell.value = (f"{len(rows)} member rows in {households} households (serials HH-7#####), made by "
                              "tests/tools/make_nsipa_test_files.py. One row per household member.")
    out.mkdir(parents=True, exist_ok=True)
    path = out / name
    wb.save(path)
    return path


def identifiers_in(path: Path) -> dict[str, set]:
    """Every value of the identifier columns in a CSV or XLSX upload file."""
    found: dict[str, set] = {k: set() for k in IDS}
    if path.suffix.lower() == ".csv":
        with path.open(newline="", encoding="utf-8-sig") as f:
            reader = csv.reader(f)
            header = next(reader)
            cols = [(k, header.index(k)) for k in IDS if k in header]
            for row in reader:
                for k, i in cols:
                    if i < len(row) and row[i]:
                        found[k].add(row[i])
    else:
        wb = openpyxl.load_workbook(path, read_only=True)
        ws = wb["Upload"] if "Upload" in wb.sheetnames else wb.worksheets[0]
        it = ws.iter_rows(values_only=True)
        header = [str(c) for c in next(it)]
        cols = [(k, header.index(k)) for k in IDS if k in header]
        for row in it:
            for k, i in cols:
                if row[i] is not None:
                    found[k].add(str(row[i]))
    return found


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--seed", type=int, default=20261221)
    p.add_argument("--check", nargs="*", default=[], type=Path, help="files whose identifiers must not be reused")
    p.add_argument("--out", type=Path, default=OUT, help=f"output folder (default {OUT})")
    a = p.parse_args(argv)
    avoid: dict[str, set] = {k: set() for k in IDS}
    for f in a.check:
        for k, v in identifiers_in(f).items():
            avoid[k] |= v
    made = generate(a.seed, avoid, dt.date.today())
    for name, n, rows in made:
        path = write(name, n, rows, a.out)
        print(f"{path}: {n} households, {len(rows)} rows")
    # The two files share nothing either.
    a1, a10 = (identifiers_in(a.out / name) for name, _ in FILES)
    assert not any(a1[k] & a10[k] for k in IDS), "the two files share an identifier"
    return 0


if __name__ == "__main__":
    sys.exit(main())
