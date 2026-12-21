"""Dry run for a file that is not uploaded yet: build the NSIPA Registry messages a batch of it would send.

    python -m tools.nsipa_dry_run_file FILE.xlsx --destination dest.json --mapping mapping.json --out FOLDER

Same code as the pipeline, in memory, sending nothing and writing nothing to DataBridge: the file reader and header
check (land), the row rules (check), the duplicate rule and the household rules (finish, databridge_tasks.ingest
._decide), then the connector's build, pack and body (cct_load pack). Records go through a JSON round trip, as they
do through the database. Message IDs and timestamps are placeholders: the real ones come from the batch.

  --destination  the destination row as the backend serves it (GET /api/v1/destinations/<id>/)
  --mapping      the source mapping config (GET /api/v1/mappings/<id>/, its "config")
  signature      env NSIPA_SIGNATURE, else the password of AIRFLOW_CONN_NSIPA_REGISTRY in --env-file

The output folder has the same files as tools/nsipa_dry_run.py (summary.json, message_<n>.json, households.jsonl,
masked_bodies.jsonl), so tests/golden/compare_dry_run.py compares it with cct-databridge.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
import time
from itertools import groupby
from pathlib import Path
from types import SimpleNamespace

MASK = "***"


def _signature(env_file: Path) -> str:
    if os.environ.get("NSIPA_SIGNATURE"):
        return os.environ["NSIPA_SIGNATURE"]
    for line in env_file.read_text(encoding="utf-8").splitlines():
        if line.startswith("AIRFLOW_CONN_NSIPA_REGISTRY="):
            return json.loads(line.split("=", 1)[1]).get("password") or ""
    return ""


class _Collect:
    """databridge_tasks.ingest._Writer without a database."""

    def __init__(self):
        self.households, self.members, self.rej_rows, self.rej_households = [], [], [], []


def stage(path: Path, mapping: dict, today: dt.date) -> tuple[dict, _Collect]:
    from databridge_tasks.ingest import check_rows, _decide
    from databridge_tasks.readers import check_headers, file_rows, row_dict
    from databridge_tasks.rules import load_rules
    from databridge_tasks.rules.households import KeyRow, find_duplicates, holds_household_on_repeat

    rules = load_rules(mapping)
    header, raw = None, []
    with path.open("rb") as f:
        for line, cells in file_rows(f, path.suffix.lstrip(".").lower(), max_field_bytes=1 << 20, copy_chunk_bytes=1 << 20):
            if header is None:
                header = [str(c).strip() for c in cells]
                hc = check_headers(rules.columns, header)
                if not hc.ok:
                    raise SystemExit(f"header check failed: missing {hc.missing}, repeated {hc.duplicated}")
                continue
            raw.append((line, row_dict(header, cells)))
    batch = f"dry-run:{path.name}"
    checked = check_rows(rules, batch, raw, today)
    keys = [KeyRow(r["row_no"], r["serial"], r["status"], r["primary_key"], r["fallback_key"]) for r in checked]
    repeats = {rp.row_no: rp for rp in find_duplicates(rules, keys)}
    rows = sorted((SimpleNamespace(**{**r, "record": json.loads(json.dumps(r["record"])) if r["record"] else None})
                   for r in checked), key=lambda r: (r.serial, r.row_no))
    w, c = _Collect(), dict.fromkeys(["rows", "households", "valid_households", "valid_members", "failed_rows",
                                      "duplicate_rows", "held_rows", "held_households", "warnings"], 0)
    for serial, members in groupby(rows, key=lambda r: r.serial):
        _decide(rules, batch, serial, list(members), repeats, holds_household_on_repeat(rules), w, c)
    c["rows"] = len(rows)
    return c, w


def main(argv=None) -> int:
    from connectors.nsipa_registry import Connector
    from connectors.nsipa_registry.jsvalues import compact
    from databridge_tasks.load import _iso_ms, delivery_key

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("file", type=Path)
    p.add_argument("--destination", type=Path, required=True)
    p.add_argument("--mapping", type=Path, required=True)
    p.add_argument("--env-file", type=Path, default=Path(".env"))
    p.add_argument("--out", type=Path, required=True)
    a = p.parse_args(argv)

    destination = json.loads(a.destination.read_text(encoding="utf-8"))
    mapping = json.loads(a.mapping.read_text(encoding="utf-8"))
    mapping = mapping.get("config", mapping)
    signature = _signature(a.env_file)
    if not signature:
        raise SystemExit("no signature (NSIPA_SIGNATURE or AIRFLOW_CONN_NSIPA_REGISTRY in --env-file)")
    counts, staged = stage(a.file, mapping, dt.date.today())
    connector = Connector(destination, mapping, signature)

    members: dict[str, list] = {}
    for m in sorted(staged.members, key=lambda m: (m["serial"], m["row_no"])):
        members.setdefault(m["serial"], []).append(m["record"])
    now_ms = int(time.time() * 1000)
    sized, blocked = [], []
    for h in sorted(staged.households, key=lambda h: h["serial"]):
        built = connector.build(h["serial"], members[h["serial"]], now_ms)
        if built.status != "READY":
            blocked.append({"serial": h["serial"], "errors": built.errors})
            continue
        sized.append(({"serial": h["serial"], "content_hash": h["content_hash"], "message": built.message,
                       "member_count": len(members[h["serial"]])}, connector.size(built)))
    a.out.mkdir(parents=True, exist_ok=True)
    lines = []
    with (a.out / "households.jsonl").open("w", encoding="utf-8") as hh, (a.out / "masked_bodies.jsonl").open("w", encoding="utf-8") as mb:
        for seq, group in enumerate(connector.pack(sized), start=1):
            key = delivery_key(f"dry-run:{a.file.name}", [g["content_hash"] for g in group])
            fmt, msg_id = connector.format_for(len(group)), connector.message_id(now_ms, key)
            body = connector.body([g["message"] for g in group], fmt, msg_id, now_ms)
            env = json.loads(body)
            assert env["signature"] == signature
            env["signature"] = MASK
            (a.out / f"message_{seq}.json").write_text(json.dumps(env, indent=2, ensure_ascii=False), encoding="utf-8")
            mb.write(json.dumps({"seq": seq, "body": compact(env)}) + "\n")
            for g in group:
                hh.write(json.dumps({"seq": seq, "serial": g["serial"], "records": members[g["serial"]]}, ensure_ascii=False) + "\n")
            lines.append({"seq": seq, "message_id": msg_id, "timestamp": _iso_ms(now_ms), "format": fmt,
                          "households": len(group), "members": sum(g["member_count"] for g in group), "body_bytes": len(body)})
    s = connector.settings
    summary = {"file": str(a.file), "method": "POST", "url": s.url, "transform": counts, "blocked": blocked,
               "settings": {"format": s.format, "households_per_message": s.households_per_message,
                            "max_members": s.max_members, "allow_synthetic": s.allow_synthetic,
                            "send_client_headers": s.send_client_headers, "send_idempotency_header": s.send_idempotency_header},
               "headers": {k: v for k, v in {**connector.sender().base_headers(), **connector.headers("<key>")}.items()
                           if v is not None and not str(v).startswith("@@@")},
               "messages": len(lines), "sent": 0, "message_lines": lines}
    (a.out / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ("file", "transform", "blocked", "messages", "headers", "sent")}, indent=2))
    return 0 if not blocked and counts["held_households"] == 0 and counts["failed_rows"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
