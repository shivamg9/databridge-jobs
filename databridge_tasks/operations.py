"""Scheduled operations: retention and the automatic retry of deliveries that never reached the destination.

Retention (cct_retention). The backend says which ended batches are due per store, using the business retention
settings. This module deletes their rows in pages and reports each store back:
  landing  landing.raw_row
  rejects  rejects.row, rejects.household
  staging  staging.member, staging.household, staging.work_row
The control and loaded schemas are never touched. Files are deleted by the backend (only it writes the file store).
Each delete is a page of `delete_rows` rows in its own transaction, so a long purge never holds a big lock. A purge
cut short is finished on the next run, and the store is reported only once it is empty, so a run is safe to repeat.

Automatic retry (cct_send_retry). The backend queues the deliveries that certainly never reached the destination
(see databridge-be apps/batches/operations.py). They are sent by the same send tasks as cct_load, then each
affected batch is reconciled.
"""

from __future__ import annotations

import logging

from sqlalchemy import delete, select
from sqlalchemy.engine import Engine

from .load import LoadContext, LoadRefused, reconcile, split
from .stores import raw_row, rejected_household, rejected_row, staged_household, staged_member, work_row

log = logging.getLogger(__name__)

STORES = {
    "landing": [(raw_row, "row_no")],
    "rejects": [(rejected_row, "row_no"), (rejected_household, "serial")],
    "staging": [(staged_member, "row_no"), (staged_household, "serial"), (work_row, "row_no")],
}


def purge_batch_store(engine: Engine, batch_id: str, what: str, delete_rows: int) -> int:
    """Deletes one store's rows of one batch, a page at a time. Returns the rows removed."""
    total = 0
    for table, key in STORES[what]:
        col = table.c[key]
        while True:
            page = select(col).where(table.c.batch_id == batch_id).limit(delete_rows)
            with engine.begin() as conn:
                n = conn.execute(delete(table).where(table.c.batch_id == batch_id, col.in_(page))).rowcount
            total += n
            if n < delete_rows:
                break
    return total


def retention(backend, engine: Engine, *, limit: int, delete_rows: int) -> dict:
    due = backend.retention_due(limit)
    summary: dict[str, dict] = {}
    for what in ("staging", "rejects", "landing"):
        batches = (due.get(what) or {}).get("batches") or []
        rows = 0
        for batch_id in batches:
            n = purge_batch_store(engine, batch_id, what, delete_rows)
            backend.report_purged(batch_id, what, n)
            rows += n
        summary[what] = {"batches": len(batches), "rows": rows, "days": (due.get(what) or {}).get("days")}
        log.info("retention %s: %s batches, %s rows removed", what, len(batches), rows)
    files = backend.purge_files(limit)["purged"]
    summary["file"] = {"batches": len(files)}
    log.info("retention files: %s removed", len(files))
    return summary


def queue_retries(backend, *, max_rounds: int, limit: int, max_parts: int) -> dict:
    """Asks the backend to queue what may be retried; returns {parts_by_type, deliveries: {id: batch}}."""
    picked = backend.auto_retry(max_rounds, limit)
    by_type: dict[str, list[str]] = {}
    for d in picked:
        by_type.setdefault(d["connector_type"], []).append(d["id"])
    log.info("send retry: %s deliveries queued", len(picked))
    return {"parts_by_type": {t: split(ids, max_parts) for t, ids in by_type.items()},
            "deliveries": {d["id"]: d["batch"] for d in picked}}


def reconcile_retried(ctx: LoadContext, deliveries: dict[str, str]) -> dict:
    """Reconciles each batch that had a delivery retried, closing only those deliveries."""
    by_batch: dict[str, list[str]] = {}
    for delivery_id, batch_id in deliveries.items():
        by_batch.setdefault(batch_id, []).append(delivery_id)
    out = {}
    for batch_id, ids in by_batch.items():
        try:
            out[batch_id] = reconcile(ctx, batch_id, close=ids)["status"]
        except LoadRefused as e:
            log.warning("batch %s not reconciled: %s", batch_id, e)
            out[batch_id] = "not reconciled"
    return out
