"""Prints the crash-test results as Markdown tables, for docs/resilience-report.md.

    .venv/Scripts/python -m tests.chaos.report [--since-line N]

Reads tests/data/generated/chaos/results.jsonl (from line N, 1-based; default: all).
"""

from __future__ import annotations

import argparse
import json
import sys

from tests.chaos.common import RESULTS


def _counts(r: dict) -> str:
    parts = []
    ic = r.get("ingest_counts") or r.get("counts")
    if ic:
        parts.append(f"landed {ic['landed']:,}, staged {ic['staged']:,}, rejected {ic['rejected']:,}, "
                     f"duplicates {ic['duplicates']}")
    ld = r.get("load")
    if ld:
        by = ", ".join(f"{k} {v}" for k, v in sorted(ld["by_status"].items()))
        parts.append(f"{ld['status']}: loaded {ld['loaded']:,} of {ld['received']:,}, balanced {ld['balanced']}, "
                     f"deliveries {ld['deliveries']} ({by}), duplicate keys at registry {ld['stub_duplicate_keys']}")
    return "; ".join(parts)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--since-line", type=int, default=1)
    args = ap.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")
    rows = [json.loads(line) for i, line in enumerate(RESULTS.read_text(encoding="utf-8").splitlines(), start=1)
            if i >= args.since_line and line.strip()]
    print("| Round | Test | Killed | When | Recovery s | Result | Final counts |")
    print("| ---: | --- | --- | --- | ---: | :---: | --- |")
    for r in rows:
        name = str(r.get("test"))
        if r.get("result") != "PASS":
            print(f"| {r.get('round')} | {name} | | | | FAIL | {r.get('error', '')[:200]} |")
            continue
        if "crashes" in r:
            for c in r["crashes"]:
                print(f"| {r['round']} | {name} | {c['killed']} | progress {c.get('progress_at_kill', '?')} | "
                      f"{c['recovery_seconds']} (up {c.get('compose_up_seconds', '?')}, healthy {c.get('healthy_seconds', '?')}) | PASS | |")
            print(f"| {r['round']} | {name} | | | | PASS | {_counts(r)} |")
        elif "restarts" in r:
            for c in r["restarts"]:
                print(f"| {r['round']} | {name} | airflow-scheduler (restart) | {c['restarted']} | "
                      f"{c['recovery_seconds']} (healthy {c['healthy_seconds']}) | PASS | |")
            print(f"| {r['round']} | {name} | | | | PASS | {_counts(r)}; highest try {max(r['tries'].values())} |")
        else:
            print(f"| {r['round']} | {name} | {r.get('killed', '')} | {r.get('when', '')} | "
                  f"{r.get('recovery_seconds', '')} | PASS | {_counts(r)} |")


if __name__ == "__main__":
    main()
