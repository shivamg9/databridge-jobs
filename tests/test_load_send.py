"""cct_load pack / send / reconcile against an in-memory backend (same delivery rules as databridge-be) and the real
NSIPA Registry connector talking to the stub in this process. No database: staging reads are replaced."""

from __future__ import annotations

import json
import threading
import uuid

import pytest

from connectors.nsipa_registry import Connector
from databridge_tasks import load
from databridge_tasks.backend_client import StatusNotAllowed
from tools.nsipa_stub.stub import State, serve

from .golden.households import MAPPING_CONFIG, golden_set

BATCH = "7b0c2f8e-1d2a-4c55-9a35-1f4f0a3a9c11"
SIGNATURE = "test-signature-not-secret"
OUTCOMES = {"ACCEPTED": ("ACCEPTED", "ACCEPTED"), "REJECTED": ("REJECTED", "REFUSED"),
            "UNCERTAIN": ("CONFIRMATION_PENDING", "CONFIRMATION_PENDING"), "FAILED": ("DELIVERY_FAILED", "NOT_SENT"),
            "RETRY": ("PENDING", "PENDING")}


def conflict(code):
    return StatusNotAllowed(409, code, code, "POST", "x")


class FakeBackend:
    """The internal API's delivery and status rules, in memory."""

    def __init__(self, destination, status="APPROVED"):
        self.batch = {"id": BATCH, "status": status, "destination": destination, "stage_counts": {}}
        self.deliveries: dict[str, dict] = {}
        self.checkpoints: dict[str, tuple] = {}
        self.store_calls = 0
        self.statuses: list[str] = []
        self.stages: dict[str, dict] = {}

    def get_batch(self, batch_id):
        return {**self.batch, "stage_counts": dict(self.stages)}

    def get_batch_mapping(self, batch_id):
        return {"config": MAPPING_CONFIG}

    def get_batch_hash(self, batch_id):
        return {"stored": "a" * 64, "current": "a" * 64, "households": 1, "matches": True}

    def change_status(self, batch_id, to, *, reason="", stage_counts=None, detail=None):
        if to != self.batch["status"]:
            self.statuses.append(to)
            self.batch["status"] = to
        return {"status": to}

    def report_stage(self, batch_id, stage, counts):
        self.stages[stage] = counts

    def get_checkpoint_detail(self, batch_id, step):
        cp = self.checkpoints.get(step)
        return (cp[0], dict(cp[1])) if cp else (-1, {})

    def save_checkpoint(self, batch_id, step, last, detail=None):
        self.checkpoints[step] = (last, json.loads(json.dumps(detail or {})))

    def delivery_summary(self, batch_id):
        by_status, members = {}, {}
        for d in self.deliveries.values():
            by_status[d["status"]] = by_status.get(d["status"], 0) + 1
            for h in d["households"]:
                members[h["status"]] = members.get(h["status"], 0) + h["member_count"]
        not_received = [{"id": d["id"], "seq": d["seq"], "status": d["status"], "household_count": len(d["households"]),
                         "record_count": sum(h["member_count"] for h in d["households"]), "last_reason": d["last_reason"]}
                        for d in sorted(self.deliveries.values(), key=lambda d: d["seq"]) if d["status"] != "ACCEPTED"]
        return {"deliveries": len(self.deliveries), "by_status": by_status, "members_by_household_status": members,
                "members": sum(members.values()), "not_received": not_received}

    def store_deliveries(self, batch_id, destination_id, items):
        self.store_calls += 1
        by_seq = {d["seq"]: d for d in self.deliveries.values()}
        for d in items:
            if d["seq"] in by_seq:
                assert by_seq[d["seq"]]["idempotency_key"] == d["idempotency_key"], "deliveries_differ"
                continue
            did = str(uuid.uuid4())
            self.deliveries[did] = {**d, "id": did, "batch": batch_id, "destination": destination_id, "status": "PENDING",
                                    "attempt_count": 0, "retry_budget_from": 0, "correlation_id": "", "last_reason": "",
                                    "households": [{**h, "status": "PENDING", "reason": ""} for h in d["households"]]}
        return self.list_deliveries(batch_id)

    def list_deliveries(self, batch_id, light=False, status=""):
        rows = [self._copy(d) for d in sorted(self.deliveries.values(), key=lambda d: d["seq"])
                if not status or d["status"] in status.split(",")]
        for d in rows:
            d["record_count"] = sum(h["member_count"] for h in d["households"])
            d["household_count"] = len(d["households"])
        return rows

    def get_delivery(self, delivery_id):
        return self._copy(self.deliveries[delivery_id])

    @staticmethod
    def _copy(d):
        return {**d, "households": [dict(h) for h in d["households"]]}

    def _households(self, d, status, reason=""):
        for h in d["households"]:
            h["status"], h["reason"] = status, reason

    def attempt_start(self, delivery_id):
        d = self.deliveries[delivery_id]
        if d["status"] == "SENDING":
            raise conflict("in_flight")
        if d["status"] not in ("PENDING", "RESEND_REQUESTED"):
            raise conflict("not_sendable")
        d["status"] = "SENDING"
        d["attempt_count"] += 1
        return self._copy(d)

    def attempt_result(self, delivery_id, *, outcome, final=False, ack=None, reason="", **_):
        d = self.deliveries[delivery_id]
        if d["status"] != "SENDING":
            raise conflict("not_sending")
        status, household = OUTCOMES[outcome]
        if outcome == "RETRY" and final:
            status, household = "DELIVERY_FAILED", "NOT_SENT"
        d["status"], d["last_reason"] = status, reason
        if ack:
            d["correlation_id"] = ack.get("correlation_id") or ""
        self._households(d, household, reason)
        return self._copy(d)

    def close_delivery(self, delivery_id):
        d = self.deliveries[delivery_id]
        if d["status"] == "SENDING":
            d["status"] = "CONFIRMATION_PENDING"
            self._households(d, "CONFIRMATION_PENDING")
        elif d["status"] in ("PENDING", "RESEND_REQUESTED"):
            d["status"] = "DELIVERY_FAILED"
            self._households(d, "NOT_SENT")
        return self._copy(d)

    def send_again(self, delivery_id):  # what a person's "Send again manually" does
        d = self.deliveries[delivery_id]
        d["status"], d["retry_budget_from"] = "RESEND_REQUESTED", d["attempt_count"]
        self._households(d, "PENDING")


class Staging:
    """Stands in for the staging, landing, rejects and loaded tables."""

    def __init__(self, households, rejected=0):
        self.households = households  # [(serial, records)]
        self.loaded: dict[int, dict] = {}
        self.rejected = rejected
        self.hash_override: dict[str, str] = {}
        rows, n = {}, 0
        for serial, records in households:
            rows[serial] = []
            for r in records:
                n += 1
                rows[serial].append((n, r))
        self.rows = rows
        self.received = n + rejected

    def staged(self, engine, batch_id, serials=None):
        keep = (lambda s: True) if serials is None else set(serials).__contains__
        hashes = {s: self.hash_override.get(s, f"hash-{s}") for s, _ in sorted(self.households) if keep(s)}
        return hashes, {s: self.rows[s] for s in hashes}

    def write_loaded(self, ctx, batch_id, delivery, members=None):
        _, members = self.staged(None, batch_id, [h["serial"] for h in delivery["households"]])
        for serial, rows in members.items():
            for row_no, _ in rows:
                self.loaded[row_no] = {"delivery": delivery["id"]}
        return 0

    def count(self, engine, table, batch_id):
        staged = sum(len(r) for _, r in self.households)
        return {"raw_row": self.received, "record": len(self.loaded), "row": self.rejected, "member": staged}[table.name]

    def pages(self, engine, batch_id, after, page):
        hashes, members = self.staged(engine, batch_id)
        serials = [s for s in hashes if after is None or s > after]
        for i in range(0, len(serials), page):
            yield [(s, hashes[s], members[s]) for s in serials[i:i + page]]

    def loaded_by_delivery(self, engine, batch_id):
        out = {}
        for v in self.loaded.values():
            out[v["delivery"]] = out.get(v["delivery"], 0) + 1
        return out


@pytest.fixture
def stub():
    state = State(signature=SIGNATURE, config={"latency_ms": 0, "jitter_ms": 0, "error_rate": 0, "error_status": 503,
                                               "timeout_rate": 0, "timeout_next": 0, "error_next": 0, "hang_seconds": 2,
                                               "duplicate_mode": "ack", "reject_serials": [], "seed": 7})
    server = serve(0, state)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield state, f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()


def destination(url, **config):
    return {"id": 1, "code": "nsipa-registry", "name": "NSIPA Registry", "connector_type": "nsipa_registry", "endpoint": url,
            "enabled": True, "config": {"households_per_message": 10, "timeout_seconds": 1, "connect_timeout_seconds": 1,
                                        "retry_base_seconds": 0.01, "retry_max_seconds": 0.02, "max_retries": 5, **config}}


@pytest.fixture
def world(stub, monkeypatch):
    state, url = stub
    households = [(s, r) for s, r in golden_set(households=40) if s.startswith("GLD-HH")][:30]
    staging = Staging(households)
    monkeypatch.setattr(load, "_staged", staging.staged)
    monkeypatch.setattr(load, "write_loaded", staging.write_loaded)
    monkeypatch.setattr(load, "_count", staging.count)
    monkeypatch.setattr(load, "staged_pages", staging.pages)
    monkeypatch.setattr(load, "_loaded_by_delivery", staging.loaded_by_delivery)

    def make(**config):
        backend = FakeBackend(destination(url, **config))
        ctx = load.LoadContext(backend=backend, engine=None, sleep=lambda s: None, clock=lambda: 1_766_000_000.0,
                               connector_factory=lambda dest, mapping: Connector(dest, mapping, SIGNATURE))
        return backend, ctx

    return state, staging, make


def run_load(backend, ctx, max_parts=4):
    load.verify(backend, BATCH)
    packed = load.pack(ctx, BATCH, max_parts)
    for part in packed["parts"]:
        load.send_part(ctx, BATCH, part)
    return packed, load.reconcile(ctx, BATCH)


def ready_members(staging, ctx, backend):
    connector = ctx.connector(backend.get_batch(BATCH))
    return sum(len(r) for s, r in staging.households if connector.build(s, r, 0).status == "READY")


def test_full_load_reconciles_and_balances(world):
    state, staging, make = world
    backend, ctx = make()
    packed, report = run_load(backend, ctx)
    assert backend.statuses == ["LOADING", "ACKNOWLEDGED", "RECONCILED"]
    assert report["balanced"] is True
    assert report["received"] == report["loaded"] + report["rejected"] + report["refused"] + report["pending"] + report["not_sent"]
    assert report["loaded"] == ready_members(staging, ctx, backend) == state.stats["members"]
    assert state.duplicates == []
    # Same message IDs and keys as stored; one request per delivery.
    sent = [r["idempotency_key"] for r in state.received]
    assert sorted(sent) == sorted(d["idempotency_key"] for d in backend.deliveries.values())
    assert all(r["signature"] == "[checked]" for r in state.received)


def test_pack_is_stored_once_and_a_repeat_sends_nothing_new(world):
    state, staging, make = world
    backend, ctx = make()
    first = load.pack(ctx, BATCH, 4)
    again = load.pack(ctx, BATCH, 4)
    assert first["parts"] == again["parts"] and len(backend.deliveries) == sum(len(p) for p in first["parts"])
    assert all(len(d["households"]) <= 10 for d in backend.deliveries.values())
    keys = [h["idempotency_key"] for d in backend.deliveries.values() for h in d["households"]]
    assert len(keys) == len(set(keys)) and all(k.startswith(f"{BATCH}:hash-") for k in keys)


def test_parts_never_exceed_the_configured_number():
    assert load.split(list(range(10)), 4) == [[0, 1, 2], [3, 4, 5], [6, 7], [8, 9]]
    assert load.split([1], 64) == [[1]] and load.split([], 4) == []


def test_retriable_errors_end_loaded_without_duplicates(world):
    state, staging, make = world
    state.set_config({"error_rate": 0.3})
    backend, ctx = make()
    _, report = run_load(backend, ctx)
    assert state.stats["errors_before_processing"] > 0
    assert report["loaded"] == ready_members(staging, ctx, backend)
    assert report["pending"] == report["refused"] == 0
    assert state.duplicates == []


def test_retries_are_capped_then_not_sent(world):
    state, staging, make = world
    state.set_config({"error_rate": 1.0})
    backend, ctx = make(max_retries=2)
    _, report = run_load(backend, ctx)
    assert all(d["status"] == "DELIVERY_FAILED" and d["attempt_count"] == 3 for d in backend.deliveries.values())
    assert report["loaded"] == 0 and report["not_sent"] > 0 and backend.batch["status"] == "PARTIALLY_LOADED"
    assert state.stats["processed"] == 0


def test_timeout_after_send_is_confirmation_pending_and_never_resent(world):
    state, staging, make = world
    state.set_config({"timeout_next": 1, "hang_seconds": 2})
    backend, ctx = make(timeout_seconds=0.5)
    _, report = run_load(backend, ctx)
    pending = [d for d in backend.deliveries.values() if d["status"] == "CONFIRMATION_PENDING"]
    assert len(pending) == 1 and pending[0]["attempt_count"] == 1
    assert [r["idempotency_key"] for r in state.received].count(pending[0]["idempotency_key"]) == 1
    assert report["pending"] == sum(h["member_count"] for h in pending[0]["households"])
    assert backend.batch["status"] == "PARTIALLY_LOADED" and state.duplicates == []
    # A second run of the send step does not send it again.
    assert load.send_delivery(ctx, BATCH, pending[0]["id"], ctx.connector(backend.get_batch(BATCH)).sender()) == "CONFIRMATION_PENDING"
    assert len(state.received) == len(backend.deliveries)


def test_send_again_manually_sends_once_and_reconciles(world):
    state, staging, make = world
    state.set_config({"error_next": 100})
    backend, ctx = make(max_retries=0)
    run_load(backend, ctx)
    assert backend.batch["status"] == "PARTIALLY_LOADED"
    state.set_config({"error_next": 0})
    for d in list(backend.deliveries.values()):
        backend.send_again(d["id"])
        load.send_part(ctx, BATCH, [d["id"]])
        report = load.reconcile(ctx, BATCH, close=[d["id"]])
    assert backend.batch["status"] == "RECONCILED"
    assert report["loaded"] == ready_members(staging, ctx, backend) and state.duplicates == []


def test_a_task_retry_after_a_crash_mid_send_does_not_resend(world):
    state, staging, make = world
    backend, ctx = make()
    packed = load.pack(ctx, BATCH, 4)
    did = packed["parts"][0][0]
    backend.attempt_start(did)  # the previous try died after recording the attempt
    assert load.send_delivery(ctx, BATCH, did, ctx.connector(backend.get_batch(BATCH)).sender()) == "CONFIRMATION_PENDING"
    assert state.received == []


def test_changed_staging_refuses_to_send(world):
    state, staging, make = world
    backend, ctx = make()
    packed = load.pack(ctx, BATCH, 4)
    did = packed["parts"][0][0]
    staging.hash_override[backend.deliveries[did]["households"][0]["serial"]] = "other"
    with pytest.raises(load.LoadRefused, match="changed since it was packed"):
        load.send_delivery(ctx, BATCH, did, ctx.connector(backend.get_batch(BATCH)).sender())
    assert state.received == [] and backend.deliveries[did]["status"] == "PENDING"


def test_refused_households_are_counted_with_reasons(world):
    state, staging, make = world
    backend, ctx = make()
    serial = staging.households[0][0]
    state.set_config({"reject_serials": [serial]})
    _, report = run_load(backend, ctx)
    assert report["refused"] > 0 and report["balanced"] and backend.batch["status"] == "PARTIALLY_LOADED"
    assert any("refused" in r for r in report["reasons"])


def test_retry_reconcile_leaves_a_loading_batch_to_cct_load(world):
    state, staging, make = world
    backend, ctx = make()
    load.pack(ctx, BATCH, 4)
    load.reconcile(ctx, BATCH, close=[])
    assert backend.batch["status"] == "LOADING"


def test_reconcile_refuses_a_batch_never_packed(world):
    _, _, make = world
    backend, ctx = make()
    with pytest.raises(load.LoadRefused, match="nothing was packed"):
        load.reconcile(ctx, BATCH)


def test_backoff_has_equal_jitter_and_a_ceiling():
    assert load.backoff(1, 2, 60, lambda: 0) == 1 and load.backoff(1, 2, 60, lambda: 1) == 2
    assert load.backoff(4, 2, 60, lambda: 1) == 16 and load.backoff(10, 2, 60, lambda: 1) == 60


def test_keys_are_deterministic():
    assert load.delivery_key(BATCH, ["a", "b"]) == load.delivery_key(BATCH, ["a", "b"]) != load.delivery_key(BATCH, ["b", "a"])
    assert load.household_key(BATCH, "h") == f"{BATCH}:h"


def test_households_failing_the_destination_checks_are_not_sent_and_counted(world):
    state, staging, make = world
    backend, ctx = make(max_members=3)
    _, report = run_load(backend, ctx)
    big = sum(len(r) for _, r in staging.households if len(r) > 3)
    assert big > 0 and report["not_sent"] == big and report["balanced"]
    assert backend.stages["pack"]["blocked_members"] == big and backend.batch["status"] == "PARTIALLY_LOADED"
    assert state.stats["members"] == report["loaded"]


def test_pack_stores_pages_with_a_checkpoint_and_resumes_after_a_crash(world, monkeypatch):
    state, staging, make = world
    backend, ctx = make()
    real = backend.store_deliveries
    calls = {"n": 0}

    def crash_on_third_page(*a, **kw):
        calls["n"] += 1
        if calls["n"] == 3:
            raise RuntimeError("worker killed")
        return real(*a, **kw)

    monkeypatch.setattr(backend, "store_deliveries", crash_on_third_page)
    with pytest.raises(RuntimeError):
        load.pack(ctx, BATCH, 4, page_households=7)
    stored_before = len(backend.deliveries)
    monkeypatch.setattr(backend, "store_deliveries", real)
    ctx.clock = lambda: 1_999_999_999.0  # a later retry: the stored timestamp is used, not the new clock
    resumed = load.pack(ctx, BATCH, 4, page_households=7)

    fresh_backend, fresh_ctx = make()
    fresh = load.pack(fresh_ctx, BATCH, 4, page_households=7)
    def key(b):
        return [(d["seq"], d["idempotency_key"], d["message_id"], d["body_bytes"]) for d in b.list_deliveries(BATCH)]

    assert stored_before > 0 and key(backend) == key(fresh_backend)
    assert resumed["counts"] == fresh["counts"] and backend.stages["pack"]["households"] == 30
    assert all(len(d["households"]) <= 7 for d in backend.deliveries.values())  # messages never span pages
