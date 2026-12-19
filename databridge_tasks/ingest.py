"""cct_ingest steps: land, plan, check (per part, in parallel), finish, clean up.

Each step reads the batch first and does nothing unless the batch is where the step expects it, so a repeated run or a
retried task is harmless. Long steps save a checkpoint per chunk through the backend (batch_checkpoint) and continue
from it. Status changes go through the backend's internal API only.

  land     RECEIVED -> LANDED       the file, streamed from the file store, into landing.raw_row (write-once)
  plan     LANDED                   chunk boundaries, split into `transform_parallelism` parts
  check    LANDED                   each row: clean, map, validate -> staging.work_row (a re-run overwrites)
  finish   LANDED -> TRANSFORMED -> PENDING_APPROVAL, or STOPPED
                                    duplicates in the file, whole households -> staging / rejects, one transaction
  cleanup                           work rows removed once the batch has left LANDED
"""

from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import logging
from dataclasses import dataclass
from itertools import groupby
from typing import Any, BinaryIO, Callable

from sqlalchemy import and_, delete, func, select, text, tuple_
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import Engine

from .backend_client import BackendClient
from .readers import FileUnreadable, check_headers, file_rows, row_dict
from .rules import DUPLICATE, FAILED, HELD, VALID, check_household, check_row, content_hash, load_rules
from .rules.households import Repeat, holds_household_on_repeat
from .rules.row import issue
from .stores import raw_row, rejected_household, rejected_row, staged_household, staged_member, work_row

log = logging.getLogger(__name__)

RECEIVED, LANDED, TRANSFORMED, PENDING_APPROVAL, STOPPED = "RECEIVED", "LANDED", "TRANSFORMED", "PENDING_APPROVAL", "STOPPED"
LAND_STEP = "land"


@dataclass
class Limits:
    """Reader limits (Airflow Variables, see dags/common/defaults.py INGEST_DEFAULTS)."""

    max_field_bytes: int
    copy_chunk_bytes: int


@dataclass
class IngestContext:
    backend: BackendClient
    engine: Engine
    open_object: Callable[[str], BinaryIO]
    limits: Limits
    today: Callable[[], dt.date] = dt.date.today


class StopBatch(Exception):
    """The batch cannot go on; the message is the stop reason the operator reads."""


class HashingStream:
    def __init__(self, src: BinaryIO):
        self.src = src
        self.sha = hashlib.sha256()

    def read(self, n: int = -1) -> bytes:
        data = self.src.read(n) if n is not None and n >= 0 else self.src.read()
        self.sha.update(data)
        return data

    def readable(self) -> bool:
        return True

    def writable(self) -> bool:
        return False

    def seekable(self) -> bool:
        return False

    def read1(self, n: int = -1) -> bytes:
        return self.read(n)

    def close(self) -> None:  # the CSV reader's text wrapper closes its stream; the checksum still needs the rest
        pass

    def readinto(self, b) -> int:
        data = self.read(len(b))
        b[: len(data)] = data
        return len(data)

    @property
    def closed(self) -> bool:
        return False

    def flush(self) -> None:  # TextIOWrapper may call it
        pass


def _stop(ctx: IngestContext, batch_id: str, reason: str, stage_counts: dict | None = None) -> dict:
    log.info("batch %s stopped: %s", batch_id, reason)
    ctx.backend.change_status(batch_id, STOPPED, reason=reason, stage_counts=stage_counts or {})
    return {"status": STOPPED, "reason": reason}


def _kind(file_key: str) -> str:
    return file_key.rsplit(".", 1)[-1].lower() if "." in file_key else ""


def _rules(ctx: IngestContext, batch_id: str):
    return load_rules(ctx.backend.get_batch_mapping(batch_id)["config"])


# ---- land ---------------------------------------------------------------------------------------------------

def land(ctx: IngestContext, batch_id: str) -> dict:
    batch = ctx.backend.get_batch(batch_id)
    if batch["status"] != RECEIVED:
        log.info("batch %s is %s: nothing to land", batch_id, batch["status"])
        return {"status": batch["status"], "skipped": True}
    if not batch.get("file_key"):
        return _stop(ctx, batch_id, "The uploaded file is no longer stored.")
    rules = _rules(ctx, batch_id)
    settings = ctx.backend.get_settings()
    chunk_rows, max_rows = int(settings["chunk_rows"]), int(settings["max_upload_rows"])
    done = ctx.backend.get_checkpoint(batch_id, LAND_STEP)
    if done >= 0:
        log.info("batch %s: continuing to land after chunk %s", batch_id, done)

    body = ctx.open_object(batch["file_key"])
    stream = HashingStream(body)
    header: list[str] | None = None
    unexpected: list[str] = []
    n, chunk_no, part = 0, -1, []

    def flush() -> None:
        nonlocal part, chunk_no
        if not part:
            return
        chunk_no += 1
        if chunk_no > done:
            rows = [{"batch_id": batch_id, "row_no": line, "raw": raw, "file_checksum": batch["file_checksum"]} for line, raw in part]
            with ctx.engine.begin() as conn:
                # Landing rows are write-once: a repeated chunk finds its rows already there and leaves them as they are.
                conn.execute(pg_insert(raw_row).on_conflict_do_nothing(index_elements=["batch_id", "row_no"]), rows)
            ctx.backend.save_checkpoint(batch_id, LAND_STEP, chunk_no, {"rows": n})
        part = []

    try:
        for line, cells in file_rows(stream, _kind(batch["file_key"]), max_field_bytes=ctx.limits.max_field_bytes,
                                     copy_chunk_bytes=ctx.limits.copy_chunk_bytes):
            if header is None:
                header = [str(c).strip() for c in cells]
                hc = check_headers(rules.columns, header)
                if not hc.ok:
                    missing = hc.missing[:10] + ([f"and {len(hc.missing) - 10} more"] if len(hc.missing) > 10 else [])
                    why = []
                    if hc.missing:
                        why.append(f"Missing: {', '.join(missing)}.")
                    if hc.duplicated:
                        why.append(f"Repeated: {', '.join(hc.duplicated[:10])}.")
                    return _stop(ctx, batch_id, "The file does not have the columns of this source. " + " ".join(why),
                                 {"land": {"columns": len(header), "missing_columns": hc.missing, "repeated_columns": hc.duplicated}})
                unexpected = hc.unexpected
                continue
            n += 1
            if n > max_rows:
                return _stop(ctx, batch_id, f"The file has more than {max_rows} rows. Split it and upload the parts.")
            part.append((line, row_dict(header, cells)))
            if len(part) >= chunk_rows:
                flush()
        flush()
        while stream.read(ctx.limits.copy_chunk_bytes):  # the rest of the bytes, for the checksum
            pass
    except FileUnreadable as e:
        return _stop(ctx, batch_id, str(e))
    finally:
        try:
            body.close()
        except Exception:  # noqa: BLE001
            pass
    if header is None:
        return _stop(ctx, batch_id, "The file is empty.")
    if stream.sha.hexdigest() != batch["file_checksum"]:
        return _stop(ctx, batch_id, "The stored file no longer matches its checksum.")
    if n == 0:
        return _stop(ctx, batch_id, "The file has no data rows.")
    counts = {"rows": n, "columns": len(header), "unexpected_columns": unexpected[:50]}
    ctx.backend.change_status(batch_id, LANDED, stage_counts={"land": counts})
    return {"status": LANDED, **counts}


# ---- plan ---------------------------------------------------------------------------------------------------

def plan(ctx: IngestContext, batch_id: str) -> list[dict]:
    """Chunks of `chunk_rows` landed rows, as [first row_no, next chunk's first row_no or None], dealt round-robin
    into `transform_parallelism` parts. Landing is write-once, so the plan is the same on every retry."""
    batch = ctx.backend.get_batch(batch_id)
    if batch["status"] != LANDED:
        log.info("batch %s is %s: nothing to check", batch_id, batch["status"])
        return []
    settings = ctx.backend.get_settings()
    chunk_rows, parallel = int(settings["chunk_rows"]), max(1, int(settings["transform_parallelism"]))
    numbered = select(raw_row.c.row_no, func.row_number().over(order_by=raw_row.c.row_no).label("rn")).where(
        raw_row.c.batch_id == batch_id).subquery()
    with ctx.engine.connect() as conn:
        starts = [r[0] for r in conn.execute(select(numbered.c.row_no).where((numbered.c.rn - 1) % chunk_rows == 0).order_by(numbered.c.row_no))]
    chunks = [[s, starts[i + 1] if i + 1 < len(starts) else None] for i, s in enumerate(starts)]
    parts = [{"part": p, "chunks": chunks[p::parallel]} for p in range(min(parallel, len(chunks)))]
    log.info("batch %s: %d chunks in %d parts", batch_id, len(chunks), len(parts))
    return [dict(p, batch_id=batch_id) for p in parts]


# ---- check (one part) ---------------------------------------------------------------------------------------

def _keyed(batch_id: str, key: str | None) -> str | None:
    """Duplicate keys are kept as a hash keyed with the batch ID: comparable inside this file only, never readable."""
    return None if key is None else hmac.new(batch_id.encode(), key.encode(), hashlib.sha256).hexdigest()


def check_rows(rules, batch_id: str, rows: list[tuple[int, dict]], today: dt.date) -> list[dict]:
    out = []
    for row_no, raw in rows:
        r = check_row(rules, raw, today)
        out.append({
            "batch_id": batch_id, "row_no": row_no, "serial": r.serial or f"(row {row_no})",
            "status": VALID if r.record is not None else FAILED, "issues": r.issues, "warnings": r.warnings,
            "record": r.record, "primary_key": _keyed(batch_id, r.primary_key), "fallback_key": _keyed(batch_id, r.fallback_key),
        })
    return out


def check_part(ctx: IngestContext, batch_id: str, part: dict) -> dict:
    batch = ctx.backend.get_batch(batch_id)
    if batch["status"] != LANDED:
        return {"part": part["part"], "skipped": True}
    rules = _rules(ctx, batch_id)
    step = f"transform-{part['part']}"
    done = ctx.backend.get_checkpoint(batch_id, step)
    today = ctx.today()
    checked = 0
    for i, (lo, hi) in enumerate(part["chunks"]):
        if i <= done:
            continue
        cond = and_(raw_row.c.batch_id == batch_id, raw_row.c.row_no >= lo, *([raw_row.c.row_no < hi] if hi is not None else []))
        with ctx.engine.begin() as conn:
            rows = [(r.row_no, r.raw) for r in conn.execute(select(raw_row.c.row_no, raw_row.c.raw).where(cond).order_by(raw_row.c.row_no))]
            out = check_rows(rules, batch_id, rows, today)
            if out:
                stmt = pg_insert(work_row)
                cols = {c: stmt.excluded[c] for c in ("serial", "status", "issues", "warnings", "record", "primary_key", "fallback_key")}
                conn.execute(stmt.on_conflict_do_update(index_elements=["batch_id", "row_no"], set_=cols), out)
        checked += len(out)
        ctx.backend.save_checkpoint(batch_id, step, i, {"rows_checked": checked})
    return {"part": part["part"], "chunks": len(part["chunks"]), "rows_checked": checked}


# ---- finish ---------------------------------------------------------------------------------------------------

def _household_key(batch_id: str, serial: str) -> str:
    return hashlib.sha256(f"{batch_id}:{serial}".encode()).hexdigest()


class _Writer:
    """Collects rows for the four output tables and writes them in bulk, one page at a time."""

    def __init__(self, conn, batch_id: str):
        self.conn, self.batch_id = conn, batch_id
        self.households, self.members, self.rej_rows, self.rej_households = [], [], [], []

    def flush(self) -> None:
        for table, rows in ((staged_household, self.households), (staged_member, self.members),
                            (rejected_household, self.rej_households), (rejected_row, self.rej_rows)):
            if rows:
                self.conn.execute(table.insert(), rows)
                rows.clear()


def _decide(rules, batch_id: str, serial: str, rows: list, repeats: dict, hold_on_repeat: bool, w: _Writer, c: dict) -> None:
    """One household: staged whole, or every row to rejects with a reason per row."""
    c["households"] += 1
    failed = [r for r in rows if r.status == FAILED]
    repeated = [r for r in rows if r.row_no in repeats]

    def reject(r, outcome: str, issues: list, dup_of=None) -> None:
        w.rej_rows.append({"batch_id": batch_id, "row_no": r.row_no, "serial": serial, "outcome": outcome,
                           "issues": issues, "duplicate_of_row": dup_of, "raw": None})  # filled in before writing
        c[{FAILED: "failed_rows", DUPLICATE: "duplicate_rows", HELD: "held_rows"}[outcome]] += 1

    def reject_repeat(r) -> None:
        rp = repeats[r.row_no]
        reject(r, DUPLICATE, [issue("DUPLICATE_IN_FILE", rp.field, rp.reason)], rp.of_row)

    def hold_all(reason: str, household_issues: list | None) -> None:
        bad = sorted(r.row_no for r in failed + repeated)
        held_note = [issue("HOUSEHOLD_HELD", None,
                           f"Another row of this household failed: row {', '.join(map(str, bad))}")] if bad else []
        for r in rows:
            if r.status == FAILED:
                reject(r, FAILED, r.issues)
            elif r.row_no in repeats:
                reject_repeat(r)
            else:
                reject(r, HELD, household_issues or held_note)
        w.rej_households.append({"batch_id": batch_id, "serial": serial, "reason": reason, "row_count": len(rows),
                                 "failed_rows": len(failed) + len(repeated)})
        c["held_households"] += 1

    if failed:
        return hold_all("VALIDATION_FAILED", None)
    if repeated and hold_on_repeat:
        return hold_all("DUPLICATE_IN_FILE", None)
    for r in repeated:  # on_repeat = drop_row: the repeat goes, the household stays
        reject_repeat(r)
    keep = [r for r in rows if r.row_no not in repeats]
    if not keep:
        return
    result = check_household(rules, serial, [r.record for r in keep])
    if not result.ok:
        return hold_all(result.issues[0]["rule"], result.issues)
    member_hashes = []
    for r, rec in zip(keep, result.members):
        h = content_hash(rec)
        member_hashes.append(h)
        w.members.append({"batch_id": batch_id, "row_no": r.row_no, "serial": serial, "record": rec, "content_hash": h})
        c["valid_members"] += 1
        c["warnings"] += len(r.warnings or [])
    w.households.append({"batch_id": batch_id, "serial": serial, "name": result.name[:400], "member_count": len(keep),
                         "content_hash": content_hash(sorted(member_hashes)), "idempotency_key": _household_key(batch_id, serial),
                         "status": "STAGED"})
    c["valid_households"] += 1


_REPEATS_SQL = text("""
WITH v AS (
  SELECT row_no, primary_key, fallback_key FROM staging.work_row WHERE batch_id = :b AND status = :valid
), p AS (
  SELECT row_no, fallback_key, min(row_no) OVER (PARTITION BY primary_key) AS first_row
  FROM v WHERE primary_key IS NOT NULL
), reg AS (
  SELECT row_no, fallback_key, false AS no_primary FROM p WHERE row_no = first_row AND fallback_key IS NOT NULL
  UNION ALL
  SELECT row_no, fallback_key, true FROM v WHERE primary_key IS NULL AND fallback_key IS NOT NULL
), f AS (
  SELECT row_no, no_primary, min(row_no) OVER (PARTITION BY fallback_key) AS first_row FROM reg
)
SELECT row_no, first_row, 'primary' AS kind FROM p WHERE row_no > first_row
UNION ALL
SELECT row_no, first_row, 'fallback' FROM f WHERE no_primary AND row_no > first_row
ORDER BY 1
""")


def repeats_in_file(conn, rules, batch_id: str) -> list[Repeat]:
    """rules.find_duplicates in SQL: a valid row repeats an earlier valid row with the same primary key; a valid row
    without a primary key repeats an earlier one with the same fallback key (rows that are themselves repeats by
    primary key do not count as earlier). Only rows in this file are compared."""
    dup = rules.duplicate
    primary, fallback = dup.get("primary") or [], dup.get("fallback") or []
    labels = {"primary": (primary[0] if primary else None, dup.get("primary_label") or " + ".join(primary)),
              "fallback": (fallback[0] if fallback else None, dup.get("fallback_label") or ", ".join(fallback))}
    out = []
    for row_no, first, kind in conn.execute(_REPEATS_SQL, {"b": batch_id, "valid": VALID}):
        field, label = labels[kind]
        out.append(Repeat(row_no, first, field, f"Same {label} as row {first}"))
    return out


def finish(ctx: IngestContext, batch_id: str) -> dict:
    batch = ctx.backend.get_batch(batch_id)
    if batch["status"] == TRANSFORMED:  # stopped between the two status changes last time
        ctx.backend.change_status(batch_id, PENDING_APPROVAL)
        return {"status": PENDING_APPROVAL}
    if batch["status"] != LANDED:
        return {"status": batch["status"], "skipped": True}
    rules = _rules(ctx, batch_id)
    settings = ctx.backend.get_settings()
    page, threshold = int(settings["chunk_rows"]), float(settings["hold_threshold_pct"])
    hold_on_repeat = holds_household_on_repeat(rules)
    c = dict.fromkeys(["rows", "households", "valid_households", "valid_members", "failed_rows", "duplicate_rows",
                       "held_rows", "held_households", "warnings"], 0)

    with ctx.engine.begin() as conn:
        # A retried finish starts from a clean slate: everything below is rebuilt in this one transaction.
        for table in (staged_member, staged_household, rejected_row, rejected_household):
            conn.execute(delete(table).where(table.c.batch_id == batch_id))
        landed = conn.execute(select(func.count()).select_from(raw_row).where(raw_row.c.batch_id == batch_id)).scalar_one()
        checked = conn.execute(select(func.count()).select_from(work_row).where(work_row.c.batch_id == batch_id)).scalar_one()
        if checked != landed:
            raise RuntimeError(f"batch {batch_id}: {landed} rows landed but {checked} checked; the check step is not complete")

        # 1. Duplicates in this file, found by the database (window functions over the keys), so memory does not
        #    grow with the file; only the repeats come back. Same rule as rules.find_duplicates.
        repeats = {rp.row_no: rp for rp in repeats_in_file(conn, rules, batch_id)}

        # 2. Households, page by page in (serial, row) order; a household cut by a page boundary waits for the next page.
        w = _Writer(conn, batch_id)
        # The raw row is read only for the rows that go to rejects (few), not for every row.
        cols = (work_row.c.row_no, work_row.c.serial, work_row.c.status, work_row.c.issues, work_row.c.warnings, work_row.c.record)
        after, carry = None, []
        while True:
            q = select(*cols).where(work_row.c.batch_id == batch_id)
            if after:
                q = q.where(tuple_(work_row.c.serial, work_row.c.row_no) > tuple_(*after))
            got = conn.execute(q.order_by(work_row.c.serial, work_row.c.row_no).limit(page)).all()
            rows = carry + list(got)
            carry = []
            if got:
                after = (got[-1].serial, got[-1].row_no)
                last_serial = got[-1].serial
                carry = [r for r in rows if r.serial == last_serial]
                rows = [r for r in rows if r.serial != last_serial]
            for serial, members in groupby(rows, key=lambda r: r.serial):
                _decide(rules, batch_id, serial, list(members), repeats, hold_on_repeat, w, c)
            c["rows"] += len(rows)
            if w.rej_rows:
                raws = dict(conn.execute(select(raw_row.c.row_no, raw_row.c.raw).where(
                    raw_row.c.batch_id == batch_id, raw_row.c.row_no.in_([r["row_no"] for r in w.rej_rows]))).all())
                for r in w.rej_rows:
                    r["raw"] = raws.get(r["row_no"])
            w.flush()
            if not got:
                break

        if c["rows"] != landed or c["rows"] != c["valid_members"] + c["failed_rows"] + c["duplicate_rows"] + c["held_rows"]:
            raise RuntimeError(f"batch {batch_id}: rows do not add up: landed={landed} {c}")
        share = (c["held_households"] / c["households"] * 100) if c["households"] else 0.0
        c["held_households_pct"] = round(share, 1)
        reason = None
        if share > threshold:
            reason = (f"{c['held_households']} of {c['households']} households did not pass the checks ({share:.1f}%; "
                      f"the limit is {threshold:g}%). This is likely the wrong file or field mapping.")
        elif not c["valid_households"]:
            reason = "No household passed the checks."
        if reason:  # nothing of a stopped batch waits for approval
            for table in (staged_member, staged_household):
                conn.execute(delete(table).where(table.c.batch_id == batch_id))

    if reason:
        return _stop(ctx, batch_id, reason, {"transform": c})
    ctx.backend.change_status(batch_id, TRANSFORMED, stage_counts={"transform": c},
                              detail={"note": f"{c['valid_households']} households ({c['valid_members']} people) ready, "
                                              f"{c['held_households']} households held"})
    ctx.backend.change_status(batch_id, PENDING_APPROVAL)
    return {"status": PENDING_APPROVAL, **c}


def cleanup(ctx: IngestContext, batch_id: str) -> dict:
    """Work rows are only needed while the batch is LANDED."""
    batch = ctx.backend.get_batch(batch_id)
    if batch["status"] in (RECEIVED, LANDED):
        return {"removed": 0, "status": batch["status"]}
    with ctx.engine.begin() as conn:
        n = conn.execute(delete(work_row).where(work_row.c.batch_id == batch_id)).rowcount
    return {"removed": n, "status": batch["status"]}


def context_from_airflow(limits: Limits) -> IngestContext:
    from .backend_client import from_airflow
    from .stores import db_engine, open_object

    return IngestContext(backend=from_airflow(), engine=db_engine(), open_object=open_object, limits=limits)


__all__: list[Any] = ["land", "plan", "check_part", "finish", "cleanup", "IngestContext", "Limits", "context_from_airflow"]
