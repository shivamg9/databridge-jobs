"""Dry run for the NSIPA Registry: build every message of a batch exactly as cct_load would, and send nothing.

    docker compose exec -T airflow-worker python - <batch_id> --out /tmp/nsipa-dry-run < tools/nsipa_dry_run.py
    docker compose cp airflow-worker:/tmp/nsipa-dry-run <local folder>

It runs the real pack step (databridge_tasks.load.pack) against a read-only view of the backend: deliveries are not
stored, no checkpoint is saved, the batch status does not change (the view reports the batch as APPROVED to the pack
step only, in memory). Then each message's exact bytes come from load.rebuild, the function the send step uses.
No Sender is ever created, so no request can leave this process.

The destination row (endpoint, ids, header settings) comes from the backend; the signature from the Airflow
connection, as in a real load. Everything written is masked: the signature is replaced with "***".

Output folder:
  summary.json        URL, headers, settings, counts, one line per message (households, bytes, message ID)
  message_<seq>.json  each envelope, signature masked
  households.jsonl    each household's staged records, in message order (for the golden comparison:
                      tests/golden/compare_dry_run.py)
  masked_bodies.jsonl each body as sent, compact JSON, signature masked
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

MASK = "***"


class ReadOnlyBackend:
    """The backend client, with every write turned into a no-op and the stored deliveries kept in memory."""

    def __init__(self, backend):
        self._b = backend
        self.stored: list[dict] = []
        self.batch: dict | None = None

    def get_batch(self, batch_id):
        batch = dict(self._b.get_batch(batch_id))
        self.batch = dict(batch)
        batch["status"] = "APPROVED"  # in memory only: pack refuses any other status
        return batch

    def get_batch_mapping(self, batch_id):
        return self._b.get_batch_mapping(batch_id)

    def get_checkpoint_detail(self, batch_id, step):
        return -1, {}

    def save_checkpoint(self, *a, **k):
        pass

    def report_stage(self, *a, **k):
        pass

    def change_status(self, *a, **k):
        pass

    def store_deliveries(self, batch_id, destination_id, items):
        self.stored.extend(items)

    def list_deliveries(self, *a, **k):
        return []


def masked(body: bytes, signature: str) -> dict:
    env = json.loads(body)
    assert env["signature"] == signature
    env["signature"] = MASK
    return env


def main(argv=None) -> int:
    from connectors.nsipa_registry.jsvalues import compact
    from databridge_tasks import load

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("batch_id")
    p.add_argument("--out", default="/tmp/nsipa-dry-run")
    p.add_argument("--page", type=int, default=2500, help="households per pack page (as the pack step)")
    a = p.parse_args(argv)

    real = load.context_from_airflow()
    ro = ReadOnlyBackend(real.backend)
    ctx = load.LoadContext(backend=ro, engine=real.engine, connector_factory=real.connector_factory)
    result = load.pack(ctx, a.batch_id, max_parts=1, page_households=a.page)
    batch = ro.batch
    connector = ctx.connector({**batch, "status": "APPROVED"})
    signature = connector._signature

    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    lines, bodies = [], 0
    with (out / "households.jsonl").open("w", encoding="utf-8") as hh:
        for d in ro.stored:
            body, members = load.rebuild(ctx, connector, a.batch_id, d)
            env = masked(body, signature)
            (out / f"message_{d['seq']}.json").write_text(json.dumps(env, indent=2, ensure_ascii=False), encoding="utf-8")
            bodies += len(body)
            lines.append({"seq": d["seq"], "message_id": d["message_id"], "timestamp": d["message_timestamp"],
                          "format": d["format"], "households": len(d["households"]),
                          "members": sum(h["member_count"] for h in d["households"]), "body_bytes": d["body_bytes"],
                          "masked_compact": compact(env)})
            for h in sorted(d["households"], key=lambda x: x["position"]):
                hh.write(json.dumps({"seq": d["seq"], "serial": h["serial"],
                                     "records": [r for _, r in members.get(h["serial"], [])]}, ensure_ascii=False) + "\n")

    sender = connector.sender()  # built only to read its headers; never used to send
    headers = {**sender.base_headers(), **connector.headers("<idempotency key>")}
    s = connector.settings
    summary = {
        "batch_id": a.batch_id, "batch_status": batch["status"], "destination": batch["destination"]["name"],
        "method": "POST", "url": s.url,
        "headers": {k: v for k, v in headers.items() if v is not None and not str(v).startswith("@@@")},
        "headers_removed": sorted(k for k, v in headers.items() if v is None or str(v).startswith("@@@")),
        "settings": {"format": s.format, "households_per_message": s.households_per_message,
                     "max_body_bytes": s.max_body_bytes, "max_members": s.max_members, "allow_synthetic": s.allow_synthetic,
                     "send_idempotency_header": s.send_idempotency_header, "send_client_headers": s.send_client_headers,
                     "pool_slots": s.pool_slots, "timeout_seconds": s.timeout},
        "signature": {"source": f"Airflow connection {s.connection_id}", "length": len(signature)},
        "counts": result["counts"], "messages": len(lines), "total_body_bytes": bodies,
        "sent": 0,
        "message_lines": [{k: v for k, v in m.items() if k != "masked_compact"} for m in lines],
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    (out / "masked_bodies.jsonl").write_text("".join(json.dumps({"seq": m["seq"], "body": m["masked_compact"]}) + "\n"
                                                     for m in lines), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ("url", "headers", "headers_removed", "counts", "messages", "sent")}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
