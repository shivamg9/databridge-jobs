"""Runs the crash tests against the running stacks, in rounds, and stops at the first failure.

    .venv/Scripts/python -m tests.chaos.run                 # all four tests, twice in a row
    .venv/Scripts/python -m tests.chaos.run --rounds 1 1 3  # tests 1 and 3 once

Needs both compose projects up (databridge-be, databridge-jobs with --profile stub). Every test uploads a fresh
synthetic file, so a run never collides with an earlier one. Results go to tests/data/generated/chaos/results.jsonl
(one line per test and round); docs/resilience-report.md is written from them.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import traceback

from tests.chaos import c1_worker_mid_transform, c2_kill_everything, c3_backend_before_trigger, c4_scheduler_restart
from tests.chaos.common import record

TESTS = {1: c1_worker_mid_transform, 2: c2_kill_everything, 3: c3_backend_before_trigger, 4: c4_scheduler_restart}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("tests", nargs="*", type=int, default=sorted(TESTS))
    ap.add_argument("--rounds", type=int, default=2)
    args = ap.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")
    summary = []
    for round_no in range(1, args.rounds + 1):
        os.environ["CHAOS_ROUND"] = str(round_no)
        for n in args.tests:
            mod = TESTS[n]
            print(f"\n=== round {round_no}, test {n}: {mod.__doc__.strip().splitlines()[0]}", flush=True)
            t0 = time.time()
            try:
                result = mod.run()
            except Exception as e:  # noqa: BLE001 - recorded, then the run stops
                traceback.print_exc()
                record({"test": n, "round": round_no, "result": "FAIL", "error": f"{type(e).__name__}: {e}"[:1000]})
                summary.append((round_no, n, "FAIL", round(time.time() - t0)))
                break
            summary.append((round_no, n, result["result"], round(time.time() - t0)))
        else:
            continue
        break
    print("\nround  test  result  seconds")
    for r, n, res, s in summary:
        print(f"{r:5}  {n:4}  {res:6}  {s:7}")
    ok = all(s[2] == "PASS" for s in summary) and len(summary) == args.rounds * len(args.tests)
    print(json.dumps({"all_passed": ok}))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
