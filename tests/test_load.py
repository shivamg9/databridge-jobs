"""cct_load's pre-send checks, the backend calls it and the reconciler use, and the reconciler schedule."""

import pytest

from common.defaults import SCHEDULE_DEFAULTS, schedule_setting
from databridge_tasks.load import LoadRefused, verify

from .test_backend_client import FakeResponse, make

BATCH = "7b0c2f8e-1d2a-4c55-9a35-1f4f0a3a9c11"


class FakeBackend:
    def __init__(self, status="APPROVED", matches=True):
        self.status, self.matches = status, matches

    def get_batch(self, batch_id):
        return {"id": batch_id, "status": self.status}

    def get_batch_hash(self, batch_id):
        return {"stored": "a" * 64, "current": "a" * 64 if self.matches else "b" * 64, "households": 243,
                "matches": self.matches}


def test_verify_passes_an_approved_unchanged_batch():
    assert verify(FakeBackend(), BATCH) == {"batch_id": BATCH, "households": 243, "batch_hash": "a" * 64}


@pytest.mark.parametrize("status", ["PENDING_APPROVAL", "REJECTED", "STOPPED"])
def test_verify_refuses_a_batch_that_is_not_approved(status):
    with pytest.raises(LoadRefused, match="Nothing was sent"):
        verify(FakeBackend(status=status), BATCH)


def test_verify_refuses_changed_households():
    with pytest.raises(LoadRefused, match="not the ones that were approved"):
        verify(FakeBackend(matches=False), BATCH)


def test_client_batch_hash_and_reconcile_calls():
    client, session, _ = make(FakeResponse(200, {"matches": True}),
                              FakeResponse(200, {"checked": 1, "started": [BATCH], "failed": []}))
    assert client.get_batch_hash(BATCH) == {"matches": True}
    assert client.reconcile_load_triggers()["started"] == [BATCH]
    assert [(c["method"], c["url"]) for c in session.calls] == [
        ("GET", f"http://backend:8000/internal/v1/batches/{BATCH}/batch-hash/"),
        ("POST", "http://backend:8000/internal/v1/load-triggers/reconcile/"),
    ]


def test_reconciler_schedule_defaults_to_every_five_minutes_and_reads_variable():
    assert SCHEDULE_DEFAULTS["databridge_trigger_reconciler_schedule"] == "*/5 * * * *"
    assert schedule_setting("databridge_trigger_reconciler_schedule", get=lambda k, d: d) == "*/5 * * * *"
    assert schedule_setting("databridge_trigger_reconciler_schedule", get=lambda k, d: "*/2 * * * *") == "*/2 * * * *"
