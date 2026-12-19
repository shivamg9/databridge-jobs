"""Golden test: the new NSIPA Registry connector builds the same household messages as the cct-databridge mapper.

The old household-mapper.js runs with `node` straight from the read-only cct-databridge folder, under Node's
permission model (read only; it cannot write anything). Both mappers get the same households and the same clock, and
their results are compared field by field: status, errors, warnings, record IDs, content hash, every message key and
value in order, and the serialised message byte for byte.

Skipped when node or the cct-databridge folder is missing. CCT_DATABRIDGE_DIR points at the folder
(default ../cct-databridge next to this repo).
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from connectors.nsipa_registry.jsvalues import compact
from connectors.nsipa_registry.mapper import Schema, build_household

from .households import MAPPING_CONFIG, golden_set

HERE = Path(__file__).resolve().parent
CCT = Path(os.environ.get("CCT_DATABRIDGE_DIR", HERE.parents[2] / "cct-databridge")).resolve()
MAPPER = CCT / "server" / "integrations" / "nsr" / "household-mapper.js"
NOW = 1797584400000  # 2026-12-18T09:40:00Z: ages depend on the clock
MAX_MEMBERS = 5

pytestmark = pytest.mark.skipif(not shutil.which("node") or not MAPPER.exists(), reason="needs node and the cct-databridge folder")


def run_old(households) -> list[dict]:
    payload = json.dumps({"now": NOW, "max_members": MAX_MEMBERS, "allow_synthetic": False,
                          "households": [{"serial": s, "records": r} for s, r in households]})
    cmd = ["node", "--experimental-permission", "--no-warnings", f"--allow-fs-read={CCT}{os.sep}*",
           f"--allow-fs-read={HERE}{os.sep}*", str(HERE / "old_mapper.js"), str(CCT)]
    done = subprocess.run(cmd, input=payload.encode(), capture_output=True, timeout=120, cwd=HERE)
    assert done.returncode == 0, done.stderr.decode()[-2000:]
    return json.loads(done.stdout)


def run_new(households) -> list[dict]:
    schema = Schema(MAPPING_CONFIG)
    out = []
    for serial, records in households:
        h = build_household(schema, serial, records, now_ms=NOW, max_members=MAX_MEMBERS, allow_synthetic=False)
        out.append({"household_serial": h.household_serial, "status": h.status, "errors": h.errors, "warnings": h.warnings,
                    "record_ids": h.record_ids, "message": h.message, "content_hash": h.content_hash, "synthetic": h.synthetic,
                    "message_json": compact(h.message) if h.message is not None else None})
    return out


@pytest.fixture(scope="module")
def results():
    households = golden_set()
    return households, run_old(households), run_new(households)


def test_same_households_and_statuses(results):
    households, old, new = results
    assert len(old) == len(new) == len(households)
    assert [(o["household_serial"], o["status"]) for o in old] == [(n["household_serial"], n["status"]) for n in new]
    assert {o["status"] for o in old} == {"READY", "VALIDATION_FAILED"}  # both kinds are covered


# Deliberate wording differences from the cct-databridge mapper: the setting names are DataBridge's own.
RENAMED = {"NSR_WEBHOOK_ALLOW_SYNTHETIC": "NSIPA_REGISTRY_ALLOW_SYNTHETIC"}


def renamed(errors: list[dict]) -> list[dict]:
    out = []
    for e in errors:
        msg = e.get("message", "")
        for a, b in RENAMED.items():
            msg = msg.replace(a, b)
        out.append({**e, "message": msg})
    return out


def test_same_errors_warnings_ids_and_hash(results):
    _, old, new = results
    for o, n in zip(old, new):
        s = o["household_serial"]
        assert n["errors"] == renamed(o["errors"]), s
        assert n["warnings"] == o["warnings"], s
        assert n["record_ids"] == o["record_ids"], s
        assert n["content_hash"] == o["content_hash"], s
        assert n["synthetic"] == o["synthetic"], s


def test_same_message_field_by_field(results):
    _, old, new = results
    compared = 0
    for o, n in zip(old, new):
        s = o["household_serial"]
        om, nm = o["message"], n["message"]
        assert list(nm) == list(om), f"{s}: household keys differ"
        for key in om:
            if key == "household_members":
                assert len(nm[key]) == len(om[key]), s
                for i, (a, b) in enumerate(zip(om[key], nm[key])):
                    assert list(b) == list(a), f"{s} member {i}: keys differ"
                    for k in a:
                        assert b[k] == a[k] and type(b[k]) is type(a[k]) or (isinstance(a[k], (int, float)) and b[k] == a[k]), f"{s} member {i} {k}"
                        compared += 1
            else:
                assert nm[key] == om[key], f"{s} {key}: {om[key]!r} != {nm[key]!r}"
                compared += 1
    assert compared > 5000  # the comparison really covered the messages


def test_same_serialised_message_bytes(results):
    _, old, new = results
    for o, n in zip(old, new):
        assert n["message_json"] == o["message_json"], o["household_serial"]


def test_every_transform_was_exercised(results):
    """Each mapping transform that produces a value produced one somewhere in the set."""
    from connectors.nsipa_registry.mapper import MAPPING

    _, old, _ = results
    sent = set()
    for o in old:
        sent.update(o["message"])
        for m in o["message"]["household_members"]:
            sent.update(m)
    if "latitude" in sent:
        sent.add("gps")  # gps_components sends latitude, longitude and accuracy_m, not its target name
    missing = sorted({e["transform"] for e in MAPPING["household"] + MAPPING["members"]
                      if e["transform"] != "none" and e["target"] in sent} ^
                     {e["transform"] for e in MAPPING["household"] + MAPPING["members"] if e["transform"] != "none"})
    assert missing == [], f"transforms never producing a value: {missing}"
