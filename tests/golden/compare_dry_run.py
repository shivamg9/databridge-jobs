"""Compare a dry run's request bodies with what cct-databridge would build for the same households.

    python -m tests.golden.compare_dry_run <dry-run folder>

The folder is the output of tools/nsipa_dry_run.py. For every message, the cct-databridge household mapper and
envelope builder (run with Node, read-only, as in test_golden_mapper.py) build the body from the same staged records,
message ID, timestamp and partner ID, with the signature masked on both sides. The bodies must be byte-identical.
Needs node and the cct-databridge folder (CCT_DATABRIDGE_DIR overrides its location).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
CCT = Path(os.environ.get("CCT_DATABRIDGE_DIR", HERE.parents[2] / "cct-databridge")).resolve()
MASK = "***"


def _ms(iso: str) -> int:
    return int(round(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000))


def main(argv=None) -> int:
    folder = Path((argv or sys.argv[1:])[0])
    summary = json.loads((folder / "summary.json").read_text(encoding="utf-8"))
    bodies = {}
    for line in (folder / "masked_bodies.jsonl").read_text(encoding="utf-8").splitlines():
        m = json.loads(line)
        bodies[m["seq"]] = m["body"]
    households: dict[int, list] = {}
    for line in (folder / "households.jsonl").read_text(encoding="utf-8").splitlines():
        h = json.loads(line)
        households.setdefault(h["seq"], []).append({"serial": h["serial"], "records": h["records"]})
    first = json.loads(bodies[min(bodies)])
    req = {"max_members": summary["settings"].get("max_members", 50), "allow_synthetic": summary["settings"]["allow_synthetic"],
           "partner_id": first["header"]["sender_id"], "signature": MASK,
           "messages": [{"seq": m["seq"], "format": m["format"], "message_id": m["message_id"],
                         "timestamp_ms": _ms(m["timestamp"]), "households": households[m["seq"]]}
                        for m in summary["message_lines"]]}
    cmd = ["node", "--experimental-permission", "--no-warnings", f"--allow-fs-read={CCT}{os.sep}*",
           f"--allow-fs-read={HERE}{os.sep}*", str(HERE / "old_envelope.js"), str(CCT)]
    done = subprocess.run(cmd, input=json.dumps(req).encode(), capture_output=True, timeout=300, cwd=HERE)
    if done.returncode:
        print(done.stderr.decode()[-2000:])
        return 2
    old = {o["seq"]: o for o in json.loads(done.stdout)}
    same, diff = 0, []
    for seq, body in sorted(bodies.items()):
        o = old[seq]
        if "failed" in o:
            diff.append((seq, f"cct-databridge refused: {o['failed'][:2]}"))
        elif o["body"] == body:
            same += 1
        else:
            i = next((k for k, (a, b) in enumerate(zip(o["body"], body)) if a != b), min(len(o["body"]), len(body)))
            diff.append((seq, f"first difference at byte {i}: cct …{o['body'][max(0, i - 60):i + 60]}… "
                              f"ours …{body[max(0, i - 60):i + 60]}…"))
    print(json.dumps({"messages": len(bodies), "households": sum(len(v) for v in households.values()),
                      "byte_identical": same, "different": len(diff)}, indent=2))
    for seq, why in diff[:5]:
        print(f"message {seq}: {why}")
    return 0 if not diff else 1


if __name__ == "__main__":
    sys.exit(main())
