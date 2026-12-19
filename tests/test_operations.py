"""Unit tests for the operations jobs (retention, automatic send retry) and the final-failure alert."""

from __future__ import annotations

import json
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from databridge_tasks import operations
from databridge_tasks.load import LoadRefused
from dags.common import alerts


class FakeEngine:
    """Returns the given rowcounts in order, one per DELETE, and records each statement."""

    def __init__(self, rowcounts):
        self.rowcounts = list(rowcounts)
        self.statements = []

    @contextmanager
    def begin(self):
        engine = self

        class Conn:
            def execute(self, stmt):
                engine.statements.append(stmt)
                return SimpleNamespace(rowcount=engine.rowcounts.pop(0) if engine.rowcounts else 0)

        yield Conn()


def test_purge_deletes_in_pages_until_a_short_page():
    engine = FakeEngine([5, 5, 2])  # landing has one table: two full pages, then a short one
    assert operations.purge_batch_store(engine, "b1", "landing", 5) == 12
    assert len(engine.statements) == 3
    sql = str(engine.statements[0])
    assert "DELETE FROM landing.raw_row" in sql and "LIMIT" in sql


def test_purge_covers_every_table_of_the_store_and_never_control_or_loaded():
    engine = FakeEngine([0, 0, 0])
    operations.purge_batch_store(engine, "b1", "staging", 100)
    tables = " ".join(str(s) for s in engine.statements)
    for name in ("staging.member", "staging.household", "staging.work_row"):
        assert name in tables
    for store in operations.STORES.values():
        for table, _ in store:
            assert table.schema not in ("control", "loaded")


class FakeBackend:
    def __init__(self, due=None, files=(), picked=()):
        self.due = due or {}
        self.files = list(files)
        self.picked = list(picked)
        self.reported = []

    def retention_due(self, limit):
        return self.due

    def report_purged(self, batch_id, what, rows):
        self.reported.append((batch_id, what, rows))

    def purge_files(self, limit):
        return {"purged": self.files}

    def auto_retry(self, max_rounds, limit):
        return self.picked


def test_retention_purges_each_due_store_and_reports_it(monkeypatch):
    removed = {("b1", "staging"): 10, ("b2", "staging"): 0, ("b1", "rejects"): 3}
    monkeypatch.setattr(operations, "purge_batch_store", lambda engine, b, what, n: removed[(b, what)])
    backend = FakeBackend(
        due={"staging": {"days": 30, "batches": ["b1", "b2"]}, "rejects": {"days": 90, "batches": ["b1"]}},
        files=["b9"],
    )
    summary = operations.retention(backend, engine=None, limit=10, delete_rows=500)
    assert backend.reported == [("b1", "staging", 10), ("b2", "staging", 0), ("b1", "rejects", 3)]
    assert summary["staging"] == {"batches": 2, "rows": 10, "days": 30}
    assert summary["landing"] == {"batches": 0, "rows": 0, "days": None}
    assert summary["file"] == {"batches": 1}


def test_retention_with_nothing_due_does_nothing(monkeypatch):
    monkeypatch.setattr(operations, "purge_batch_store", lambda *a: pytest.fail("nothing is due"))
    backend = FakeBackend()
    operations.retention(backend, engine=None, limit=10, delete_rows=500)
    assert backend.reported == []


def test_queue_retries_groups_by_destination_and_splits_into_parts():
    picked = [{"id": f"d{i}", "batch": "b1" if i < 3 else "b2", "connector_type": "nsipa_registry", "round": 1}
              for i in range(5)]
    out = operations.queue_retries(FakeBackend(picked=picked), max_rounds=3, limit=200, max_parts=2)
    parts = out["parts_by_type"]["nsipa_registry"]
    assert len(parts) == 2 and sorted(sum(parts, [])) == [f"d{i}" for i in range(5)]
    assert out["deliveries"] == {"d0": "b1", "d1": "b1", "d2": "b1", "d3": "b2", "d4": "b2"}


def test_queue_retries_with_nothing_to_retry():
    assert operations.queue_retries(FakeBackend(), max_rounds=3, limit=200, max_parts=4) == \
        {"parts_by_type": {}, "deliveries": {}}


def test_reconcile_retried_closes_only_the_retried_deliveries_per_batch(monkeypatch):
    calls = []

    def fake_reconcile(ctx, batch_id, close=None):
        calls.append((batch_id, sorted(close)))
        if batch_id == "b2":
            raise LoadRefused("busy")
        return {"status": "RECONCILED"}

    monkeypatch.setattr(operations, "reconcile", fake_reconcile)
    out = operations.reconcile_retried(None, {"d1": "b1", "d2": "b1", "d3": "b2"})
    assert calls == [("b1", ["d1", "d2"]), ("b2", ["d3"])]
    assert out == {"b1": "RECONCILED", "b2": "not reconciled"}


# --- alerts -----------------------------------------------------------------------------------------------------


def _hook(monkeypatch, hook):
    """Installs a stand-in airflow.sdk exposing BaseHook (Airflow is not installed in the unit-test venv)."""
    import sys
    import types

    sdk = types.ModuleType("airflow.sdk")
    sdk.BaseHook = hook
    pkg = types.ModuleType("airflow")
    pkg.sdk = sdk
    monkeypatch.setitem(sys.modules, "airflow", pkg)
    monkeypatch.setitem(sys.modules, "airflow.sdk", sdk)


def _context(exc=None):
    ti = SimpleNamespace(dag_id="cct_load", task_id="send_nsipa_registry", map_index=2, run_id="r1", try_number=4)
    run = SimpleNamespace(run_id="cct_load__abc", conf={"batch_id": "b1"})
    return {"task_instance": ti, "dag_run": run, "exception": exc}


def test_alert_payload_carries_no_row_data_and_redacts_long_numbers():
    p = alerts.alert_payload(_context(ValueError("row with NIN 912345678901 failed " + "x" * 400)))
    assert p["dag_id"] == "cct_load" and p["batch_id"] == "b1" and p["map_index"] == 2 and p["try_number"] == 4
    assert "912345678901" not in p["error"] and "[redacted]" in p["error"]
    assert len(p["error"]) <= 300


def test_webhook_is_skipped_without_a_connection(monkeypatch):
    class NoHook:
        @staticmethod
        def get_connection(conn_id):
            raise LookupError(conn_id)

    _hook(monkeypatch, NoHook)
    assert alerts.send_webhook({"x": 1}, get=lambda k, d: d, post=lambda *a, **k: pytest.fail("no post")) is False


def test_webhook_posts_with_bearer_and_configured_timeout(monkeypatch):
    class Hook:
        @staticmethod
        def get_connection(conn_id):
            assert conn_id == "my_hook"
            return SimpleNamespace(host="https://alerts.example/hook", schema=None, password="tok")

    _hook(monkeypatch, Hook)
    sent = {}

    def post(url, data, headers, timeout):
        sent.update(url=url, data=json.loads(data), headers=headers, timeout=timeout)
        return SimpleNamespace(status_code=204)

    settings = {"databridge_alert_webhook_conn_id": "my_hook", "databridge_alert_timeout_seconds": 2}
    assert alerts.send_webhook({"event": "task_failed"}, get=lambda k, d: settings.get(k, d), post=post) is True
    assert sent["url"] == "https://alerts.example/hook" and sent["timeout"] == 2.0
    assert sent["headers"]["Authorization"] == "Bearer tok" and sent["data"] == {"event": "task_failed"}


def test_webhook_failure_never_raises(monkeypatch):
    class Hook:
        @staticmethod
        def get_connection(conn_id):
            return SimpleNamespace(host="https://alerts.example/hook", schema=None, password="")

    _hook(monkeypatch, Hook)

    def post(*a, **k):
        raise ConnectionError("down")

    assert alerts.send_webhook({}, get=lambda k, d: d, post=post) is False
