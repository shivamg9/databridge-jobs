"""cct_load and cct_retry steps: verify, pack, send, reconcile.

The backend starts cct_load only after a person approved the batch (run_id cct_load__<batch_id>). This module holds
no business decisions: the destination comes from the batch's destination row, the message rules from the
destination's connector (connectors/<connector_type>), and every status change goes through the backend.

  verify     APPROVED (or LOADING on a re-run)   the batch hash still matches what was approved
  pack       APPROVED -> LOADING   staged households -> messages within the destination's household and byte limits,
                                   stored once as control.nsr_delivery rows (idempotency key = batch ID + household
                                   content hashes). A repeated pack returns the stored deliveries.
  send       per delivery          attempt-start (SENDING, recorded before the request leaves) -> send -> attempt-result.
                                   Only a failure before the request reached the destination (RETRY: connect errors,
                                   429, 503) is sent again, with backoff. Anything that may have arrived is
                                   CONFIRMATION_PENDING and waits for a person; it is never resent automatically.
  reconcile                        received = loaded + rejected + refused + pending + not sent. Saves the report,
                                   then RECONCILED, or PARTIALLY_LOADED with the reasons.

The message body is not stored: send rebuilds it from staging with the delivery's stored timestamp, so every attempt
sends the same bytes, and checks that it has the stored size before sending.
"""

from __future__ import annotations

import hashlib
import logging
import random
import time
from dataclasses import dataclass, field
from itertools import groupby
from typing import Any, Callable

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import Engine

from .backend_client import StatusNotAllowed
from .stores import loaded_record, raw_row, rejected_row, staged_household, staged_member

log = logging.getLogger(__name__)

APPROVED, LOADING, ACKNOWLEDGED = "APPROVED", "LOADING", "ACKNOWLEDGED"
PARTIALLY_LOADED, RECONCILED = "PARTIALLY_LOADED", "RECONCILED"
SENDABLE = ("PENDING", "RESEND_REQUESTED")
OPEN = ("PENDING", "SENDING")  # what cct_load's reconcile closes once every send task has ended
PENDING_HOUSEHOLD = ("PENDING", "CONFIRMATION_PENDING")
MAX_REASONS = 20
AFTER_PACK = (LOADING, ACKNOWLEDGED, PARTIALLY_LOADED, RECONCILED)


class LoadRefused(Exception):
    """The batch must not be sent. Not retried: repeating the check gives the same answer."""


@dataclass
class LoadContext:
    backend: Any
    engine: Engine
    connector_factory: Callable[[dict, dict], Any]  # (destination row, mapping config) -> Connector
    clock: Callable[[], float] = time.time
    sleep: Callable[[float], None] = time.sleep
    rand: Callable[[], float] = random.random
    _connectors: dict = field(default_factory=dict)

    def connector(self, batch: dict):
        destination = batch.get("destination")
        if not destination:
            raise LoadRefused(f"Batch {batch['id']} has no destination. Nothing was sent.")
        key = (batch["id"], destination["id"])
        if key not in self._connectors:
            mapping = self.backend.get_batch_mapping(batch["id"])["config"]
            self._connectors[key] = self.connector_factory(destination, mapping)
        return self._connectors[key]


def household_key(batch_id: str, content_hash: str) -> str:
    return f"{batch_id}:{content_hash}"


def delivery_key(batch_id: str, content_hashes: list[str]) -> str:
    return f"{batch_id}:" + hashlib.sha256("\n".join(content_hashes).encode()).hexdigest()


def backoff(attempt: int, base: float, maximum: float, rand: Callable[[], float]) -> float:
    """Equal jitter: between half and all of min(max, base * 2^(attempt-1))."""
    ceiling = min(maximum, base * (2 ** max(0, attempt - 1)))
    return ceiling / 2 + rand() * ceiling / 2


def split(items: list, parts: int) -> list[list]:
    """Items in order, in at most `parts` non-empty groups of near-equal size (for dynamic task mapping)."""
    if not items:
        return []
    parts = max(1, min(parts, len(items)))
    size, extra = divmod(len(items), parts)
    out, start = [], 0
    for i in range(parts):
        end = start + size + (1 if i < extra else 0)
        out.append(items[start:end])
        start = end
    return out


# ---- verify ---------------------------------------------------------------------------------------------------

def verify(backend, batch_id: str, allowed: tuple[str, ...] = (APPROVED, LOADING)) -> dict:
    """cct_load allows APPROVED (and LOADING, a re-run after pack); cct_retry allows the statuses after LOADING."""
    batch = backend.get_batch(batch_id)
    if batch["status"] not in allowed:
        raise LoadRefused(f"Batch {batch_id} is {batch['status']}, not {' or '.join(allowed)}. Nothing was sent.")
    check = backend.get_batch_hash(batch_id)
    if not check["matches"]:
        raise LoadRefused("The stored households are not the ones that were approved. Nothing was sent.")
    return {"batch_id": batch_id, "households": check["households"], "batch_hash": check["stored"]}


# ---- staging ----------------------------------------------------------------------------------------------------

def _staged(engine: Engine, batch_id: str, serials: list[str] | None = None) -> tuple[dict, dict]:
    """({serial: content_hash}, {serial: [(row_no, record), ...]}) in serial and row order, for the given serials
    (one delivery). Never called for a whole batch."""
    hq = select(staged_household.c.serial, staged_household.c.content_hash).where(staged_household.c.batch_id == batch_id)
    mq = select(staged_member.c.serial, staged_member.c.row_no, staged_member.c.record).where(staged_member.c.batch_id == batch_id)
    if serials is not None:
        hq = hq.where(staged_household.c.serial.in_(serials))
        mq = mq.where(staged_member.c.serial.in_(serials))
    with engine.connect() as conn:
        hashes = {s: h for s, h in conn.execute(hq.order_by(staged_household.c.serial))}
        rows = conn.execute(mq.order_by(staged_member.c.serial, staged_member.c.row_no)).all()
    members = {s: [(r.row_no, r.record) for r in g] for s, g in groupby(rows, key=lambda r: r.serial)}
    return hashes, members


def staged_pages(engine: Engine, batch_id: str, after: str | None, page: int):
    """The staged households after serial `after`, `page` households at a time, each with its members:
    yields [(serial, content_hash, [(row_no, record), ...]), ...]. Memory: one page."""
    while True:
        q = select(staged_household.c.serial, staged_household.c.content_hash).where(staged_household.c.batch_id == batch_id)
        if after is not None:
            q = q.where(staged_household.c.serial > after)
        with engine.connect() as conn:
            heads = conn.execute(q.order_by(staged_household.c.serial).limit(page)).all()
            if not heads:
                return
            first, last = heads[0].serial, heads[-1].serial
            rows = conn.execute(select(staged_member.c.serial, staged_member.c.row_no, staged_member.c.record)
                                .where(staged_member.c.batch_id == batch_id, staged_member.c.serial >= first,
                                       staged_member.c.serial <= last)
                                .order_by(staged_member.c.serial, staged_member.c.row_no)).all()
        members = {s: [(r.row_no, r.record) for r in g] for s, g in groupby(rows, key=lambda r: r.serial)}
        yield [(h.serial, h.content_hash, members.get(h.serial, [])) for h in heads]
        after = last


# ---- pack -------------------------------------------------------------------------------------------------------

PACK_STEP = "pack"


def pack(ctx: LoadContext, batch_id: str, max_parts: int, page_households: int = 2500) -> dict:
    """Staged households -> messages, stored page by page with a checkpoint after each page.

    A page is `page_households` households in serial order; messages never span pages, so the grouping is the same
    whether the step ran once or resumed after a crash. The message timestamp is fixed when the step first starts
    (saved in the checkpoint), so a resumed pack builds the same messages. Memory: one page."""
    batch = ctx.backend.get_batch(batch_id)
    if batch["status"] not in (APPROVED, LOADING):
        raise LoadRefused(f"Batch {batch_id} is {batch['status']}; nothing to pack.")
    destination = batch.get("destination") or {}
    last_seq, cp = ctx.backend.get_checkpoint_detail(batch_id, PACK_STEP)
    counts = cp.get("counts") or {"deliveries": 0, "households": 0, "members": 0, "blocked_households": 0,
                                  "blocked_members": 0, "blocked": []}
    if not cp.get("done"):
        connector = ctx.connector(batch)
        now_ms = int(cp.get("now_ms") or ctx.clock() * 1000)
        if last_seq < 0:
            last_seq = 0
            ctx.backend.save_checkpoint(batch_id, PACK_STEP, 0, {"now_ms": now_ms, "after": None, "counts": counts})
        elif cp.get("after"):
            log.info("batch %s: continuing to pack after household %s (message %s)", batch_id, cp["after"], last_seq)
        for page in staged_pages(ctx.engine, batch_id, cp.get("after"), page_households):
            sized = []
            for serial, content_hash, rows in page:
                records = [r for _, r in rows]
                h = connector.build(serial, records, now_ms)
                if h.status != "READY":
                    reason = "; ".join(e["message"] for e in h.errors)[:300] or h.status
                elif not connector.fits_alone(n := connector.size(h)):
                    reason = f"The household message is {n} bytes, over the destination limit."
                else:
                    sized.append(({"serial": serial, "content_hash": content_hash, "member_count": len(records),
                                   "message": h.message}, n))
                    continue
                counts["blocked_households"] += 1
                counts["blocked_members"] += len(records)
                if len(counts["blocked"]) < MAX_REASONS:
                    counts["blocked"].append({"serial": serial, "members": len(records), "reason": reason})
            items = []
            for group in connector.pack(sized):
                last_seq += 1
                key = delivery_key(batch_id, [g["content_hash"] for g in group])
                fmt = connector.format_for(len(group))
                msg_id = connector.message_id(now_ms, key)
                body = connector.body([g["message"] for g in group], fmt, msg_id, now_ms)
                items.append({
                    "seq": last_seq, "idempotency_key": key, "message_id": msg_id, "message_timestamp": _iso_ms(now_ms),
                    "format": fmt, "body_bytes": len(body),
                    "households": [{"position": i, "serial": g["serial"], "content_hash": g["content_hash"],
                                    "idempotency_key": household_key(batch_id, g["content_hash"]), "member_count": g["member_count"]}
                                   for i, g in enumerate(group, start=1)],
                })
            if items:
                ctx.backend.store_deliveries(batch_id, destination["id"], items)
                counts["deliveries"] += len(items)
                counts["households"] += sum(len(i["households"]) for i in items)
                counts["members"] += sum(h["member_count"] for i in items for h in i["households"])
            ctx.backend.save_checkpoint(batch_id, PACK_STEP, last_seq, {"now_ms": now_ms, "after": page[-1][0], "counts": counts})
        ctx.backend.save_checkpoint(batch_id, PACK_STEP, last_seq, {"now_ms": now_ms, "done": True, "counts": counts})
        ctx.backend.report_stage(batch_id, "pack", counts)
    if batch["status"] == APPROVED:
        ctx.backend.change_status(batch_id, LOADING, detail={"note": f"{counts['deliveries']} messages to "
                                                             f"{destination.get('name', 'the destination')}"})
    ids = [d["id"] for d in ctx.backend.list_deliveries(batch_id, light=True, status=",".join(SENDABLE))]
    log.info("batch %s: %s deliveries stored, %s to send, %s households blocked", batch_id, counts["deliveries"],
             len(ids), counts["blocked_households"])
    return {"connector_type": destination.get("connector_type"), "parts": split(ids, max_parts),
            "counts": {k: v for k, v in counts.items() if k != "blocked"}}


def _iso_ms(ms: int) -> str:
    from datetime import datetime, timezone

    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _ms(iso: str) -> int:
    from datetime import datetime

    return int(round(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000))


# ---- send -------------------------------------------------------------------------------------------------------

def rebuild(ctx: LoadContext, connector, batch_id: str, delivery: dict) -> tuple[bytes, dict]:
    """The delivery's exact bytes, from staging and the stored timestamp. Refuses if staging changed."""
    households = sorted(delivery["households"], key=lambda h: h["position"])
    serials = [h["serial"] for h in households]
    hashes, members = _staged(ctx.engine, batch_id, serials)
    ts = _ms(delivery["message_timestamp"])
    messages = []
    for h in households:
        if hashes.get(h["serial"]) != h["content_hash"]:
            raise LoadRefused(f"Household {h['serial']} changed since it was packed. Nothing was sent.")
        built = connector.build(h["serial"], [r for _, r in members.get(h["serial"], [])], ts)
        if built.status != "READY":
            raise LoadRefused(f"Household {h['serial']} no longer passes the destination checks. Nothing was sent.")
        messages.append(built.message)
    body = connector.body(messages, delivery["format"], delivery["message_id"], ts)
    if len(body) != delivery["body_bytes"]:
        raise LoadRefused(f"Message {delivery['seq']} rebuilt to {len(body)} bytes, not the {delivery['body_bytes']} packed. "
                          "Nothing was sent.")
    return body, members


def write_loaded(ctx: LoadContext, batch_id: str, delivery: dict, members: dict | None = None) -> int:
    """loaded.record for every person of an accepted delivery: the delivery outcome only. Upsert, safe to repeat."""
    if members is None:
        _, members = _staged(ctx.engine, batch_id, [h["serial"] for h in delivery["households"]])
    keys = {h["serial"]: h["idempotency_key"] for h in delivery["households"]}
    rows = [{"batch_id": batch_id, "row_no": row_no, "serial": serial, "internal_record_id": str(rec.get("internal_record_id") or ""),
             "destination_id": delivery["destination"], "delivery_id": delivery["id"], "idempotency_key": keys[serial],
             "correlation_id": delivery.get("correlation_id") or ""}
            for serial in keys for row_no, rec in members.get(serial, [])]
    if not rows:
        return 0
    with ctx.engine.begin() as conn:
        stmt = pg_insert(loaded_record).values(rows)
        conn.execute(stmt.on_conflict_do_update(
            index_elements=[loaded_record.c.batch_id, loaded_record.c.row_no],
            set_={"delivery_id": stmt.excluded.delivery_id, "correlation_id": stmt.excluded.correlation_id,
                  "idempotency_key": stmt.excluded.idempotency_key}))
    return len(rows)


def _result(ctx: LoadContext, delivery_id: str, **result) -> dict:
    try:
        return ctx.backend.attempt_result(delivery_id, **result)
    except StatusNotAllowed as e:
        if e.code != "not_sending":
            raise
        # The backend saved an earlier copy of this answer (its reply was lost): read what it stored.
        return ctx.backend.get_delivery(delivery_id)


def send_delivery(ctx: LoadContext, batch_id: str, delivery_id: str, sender, batch: dict | None = None) -> str:
    """Sends one delivery. Returns its final status. Never sends a delivery whose last attempt may have arrived.
    `batch`: the batch as already read by the caller (it is used only to choose the connector)."""
    delivery = ctx.backend.get_delivery(delivery_id)
    if delivery["status"] == "SENDING":
        # A previous try of this task stopped mid-send: the message may have arrived. A person decides.
        return ctx.backend.close_delivery(delivery_id)["status"]
    if delivery["status"] not in SENDABLE:
        log.info("delivery %s is %s: not sent", delivery_id, delivery["status"])
        return delivery["status"]
    batch = batch or ctx.backend.get_batch(batch_id)
    connector = ctx.connector(batch)
    s = connector.settings
    body, members = rebuild(ctx, connector, batch_id, delivery)
    while True:
        try:
            started = ctx.backend.attempt_start(delivery_id)
        except StatusNotAllowed as e:
            if e.code == "in_flight":
                return ctx.backend.close_delivery(delivery_id)["status"]
            log.info("delivery %s may not be sent now (%s)", delivery_id, e.code)
            return ctx.backend.get_delivery(delivery_id)["status"]
        res = connector.send(sender, body, delivery["idempotency_key"])
        fields = {"http_status": res.http_status, "duration_ms": res.duration_ms, "error_code": res.error_code or "",
                  "reason": res.reason, "ack": res.ack, "response_excerpt": getattr(res, "response_excerpt", None)}
        if res.outcome == "RETRY":
            used = started["attempt_count"] - started.get("retry_budget_from", 0)
            if used > s.max_retries:
                return _result(ctx, delivery_id, outcome="RETRY", final=True, **fields)["status"]
            _result(ctx, delivery_id, outcome="RETRY", **fields)
            wait = backoff(used, s.retry_base_seconds, s.retry_max_seconds, ctx.rand)
            log.info("delivery %s seq %s: not received (%s); try %s of %s in %.1fs", delivery_id, delivery["seq"],
                     res.error_code or res.http_status, used + 1, s.max_retries + 1, wait)
            ctx.sleep(wait)
            continue
        saved = _result(ctx, delivery_id, outcome=res.outcome, **fields)
        if saved["status"] == "ACCEPTED":
            write_loaded(ctx, batch_id, {**delivery, **saved, "households": delivery["households"]}, members)
        log.info("delivery %s seq %s: %s (%s households, %s ms)", delivery_id, delivery["seq"], saved["status"],
                 len(delivery["households"]), res.duration_ms)
        return saved["status"]


def send_part(ctx: LoadContext, batch_id: str | None, delivery_ids: list[str]) -> dict:
    """One mapped send task: its deliveries in order, over one keep-alive connection per destination. batch_id None:
    the deliveries may come from several batches (cct_send_retry); each one's batch is read from the delivery."""
    senders: dict = {}
    batches: dict[str, dict] = {}  # read once per task: only the destination and connector are taken from it
    out: dict[str, int] = {}
    try:
        for delivery_id in delivery_ids:
            bid = batch_id or ctx.backend.get_delivery(delivery_id)["batch"]
            if bid not in batches:
                batches[bid] = ctx.backend.get_batch(bid)
            batch = batches[bid]
            key = (batch.get("destination") or {}).get("id")
            if key not in senders:
                senders[key] = ctx.connector(batch).sender()
            status = send_delivery(ctx, bid, delivery_id, senders[key], batch)
            out[status] = out.get(status, 0) + 1
    finally:
        for sender in senders.values():
            sender.close()
    return out


# ---- reconcile --------------------------------------------------------------------------------------------------

def _count(engine: Engine, table, batch_id: str) -> int:
    with engine.connect() as conn:
        return conn.execute(select(func.count()).select_from(table).where(table.c.batch_id == batch_id)).scalar_one()


def _loaded_by_delivery(engine: Engine, batch_id: str) -> dict[str, int]:
    with engine.connect() as conn:
        rows = conn.execute(select(loaded_record.c.delivery_id, func.count()).where(loaded_record.c.batch_id == batch_id)
                            .group_by(loaded_record.c.delivery_id)).all()
    return {str(d): n for d, n in rows}


def reconcile(ctx: LoadContext, batch_id: str, close: list[str] | None = None) -> dict:
    """Balances the batch and moves it on. `close`: deliveries to close first (cct_load: every open one; cct_retry and
    cct_send_retry: their own), so an attempt left SENDING becomes CONFIRMATION_PENDING and an unsent one
    DELIVERY_FAILED. Works from counts (the backend's delivery summary and SQL counts), never the whole batch."""
    status = ctx.backend.get_batch(batch_id)["status"]
    if status not in AFTER_PACK:
        raise LoadRefused(f"Batch {batch_id} is {status}: nothing was packed or sent, so there is nothing to reconcile.")
    light = ctx.backend.list_deliveries(batch_id, light=True)
    for d in light:
        if (close is None and d["status"] in OPEN) or (close and d["id"] in close and d["status"] in OPEN + ("RESEND_REQUESTED",)):
            ctx.backend.close_delivery(d["id"])
    # loaded.record for every accepted delivery (also those a person marked as received), where rows are missing.
    have = _loaded_by_delivery(ctx.engine, batch_id)
    for d in ctx.backend.list_deliveries(batch_id, light=True, status="ACCEPTED"):
        if have.get(d["id"], 0) < d["record_count"]:
            write_loaded(ctx, batch_id, ctx.backend.get_delivery(d["id"]))

    batch = ctx.backend.get_batch(batch_id)
    summary = ctx.backend.delivery_summary(batch_id)
    received = _count(ctx.engine, raw_row, batch_id)
    loaded = _count(ctx.engine, loaded_record, batch_id)
    rejected = _count(ctx.engine, rejected_row, batch_id)
    staged = _count(ctx.engine, staged_member, batch_id)
    m = summary["members_by_household_status"]
    refused = m.get("REFUSED", 0)
    pending = sum(m.get(s, 0) for s in PENDING_HOUSEHOLD + ("SENDING",))
    blocked_members = max(0, staged - summary["members"])
    not_sent = m.get("NOT_SENT", 0) + blocked_members
    labels = {"REJECTED": "refused", "CONFIRMATION_PENDING": "confirmation pending", "DELIVERY_FAILED": "not sent",
              "RESEND_REQUESTED": "waiting to be sent again", "PENDING": "waiting to be sent", "SENDING": "being sent"}
    reasons = [f"Message {d['seq']} ({d['household_count']} households): {labels.get(d['status'], d['status'])}. "
               f"{d.get('last_reason') or ''}".strip() for d in summary["not_received"][:MAX_REASONS]]
    if blocked_members:
        blocked_households = ((batch.get("stage_counts") or {}).get("pack") or {}).get("blocked_households", "some")
        reasons.append(f"{blocked_households} households ({blocked_members} people) did not pass the destination checks and were not sent.")
    accounted = loaded + rejected + refused + pending + not_sent
    balanced = accounted == received
    if not balanced:
        reasons.append(f"The report does not balance: {received} received, {accounted} accounted for.")
    report = {"received": received, "loaded": loaded, "rejected": rejected, "refused": refused, "pending": pending,
              "not_sent": not_sent, "balanced": balanced, "deliveries": summary["deliveries"],
              "deliveries_by_status": summary["by_status"], "reasons": reasons[:MAX_REASONS]}
    ctx.backend.report_stage(batch_id, "reconcile", report)

    complete = balanced and refused == pending == not_sent == 0
    status = batch["status"]
    note = f"{loaded} of {received} people loaded; {rejected} rejected before approval"
    if status == LOADING and close is not None:
        pass  # cct_retry while cct_load is still sending: cct_load's own reconcile moves the batch on
    elif status == LOADING:
        if complete:
            ctx.backend.change_status(batch_id, ACKNOWLEDGED, detail={"note": note})
            status = ACKNOWLEDGED
        else:
            ctx.backend.change_status(batch_id, PARTIALLY_LOADED, reason=" ".join(reasons)[:2000], detail={"note": note})
            status = PARTIALLY_LOADED
    if status in (ACKNOWLEDGED, PARTIALLY_LOADED) and complete:  # RECONCILED is final: only the report is refreshed
        ctx.backend.change_status(batch_id, RECONCILED, detail={"note": note})
        status = RECONCILED
    log.info("batch %s: %s; %s", batch_id, status, {k: v for k, v in report.items() if k != "reasons"})
    return {"status": status, **report}


def context_from_airflow() -> LoadContext:
    """Backend client, record-schema engine and the connector for each destination type (connectors/<type>)."""
    import connectors

    from .backend_client import from_airflow
    from .stores import db_engine

    def factory(destination: dict, mapping: dict):
        return connectors.load(destination["connector_type"]).from_airflow(destination, mapping)

    return LoadContext(backend=from_airflow(), engine=db_engine(), connector_factory=factory)
