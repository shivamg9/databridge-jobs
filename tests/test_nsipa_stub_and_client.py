"""The NSIPA Registry stub's behaviours and the connector's classification of every kind of answer."""

from __future__ import annotations

import json
import threading

import pytest
import requests

from connectors.nsipa_registry.client import Sender, classify, redact
from connectors.nsipa_registry.payload import ENVELOPE_BYTES, pack
from tools.nsipa_stub.stub import State, default_config, serve

SIG = "stub-test-signature"


@pytest.fixture
def stub():
    state = State(signature=SIG, config={**default_config(), "hang_seconds": 1.5, "seed": 1})
    server = serve(0, state)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield state, f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()


def envelope(msg_id="CCTDB-1-abc", ids=("R1",), signature=SIG):
    records = [{"internal_record_id": i, "nsr_household_serial": f"S-{i}", "household_members": [{}]} for i in ids]
    return json.dumps({"header": {"message_id": msg_id, "sender_id": "CCT_DATABRIDGE", "timestamp": "2026-12-18T00:00:00Z"},
                       "signature": signature, "message": {"records": records}}).encode()


def sender(timeout=5.0):
    return Sender(connect_timeout=1, timeout=timeout)


def test_ack_is_accepted_and_recorded_without_the_signature(stub):
    state, url = stub
    res = sender().send(f"{url}/partner/ingest_data?data_model=X", envelope(), {"Idempotency-Key": "k1"})
    assert res.outcome == "ACCEPTED" and res.ack["correlation_id"]
    entry = state.received[0]
    assert entry["idempotency_key"] == "k1" and entry["query"] == {"data_model": "X"} and SIG not in json.dumps(entry)
    assert entry["user_agent"] == "CCT-DataBridge-NSR-Webhook"


def test_wrong_signature_is_a_configuration_failure(stub):
    _, url = stub
    assert sender().send(f"{url}/partner/ingest_data", envelope(signature="wrong"), {}).outcome == "FAILED"


def test_errors_before_processing_are_retriable_and_not_processed(stub):
    state, url = stub
    state.set_config({"error_next": 1, "error_status": 503})
    assert sender().send(f"{url}/partner/ingest_data", envelope(), {"Idempotency-Key": "k"}).outcome == "RETRY"
    state.set_config({"error_next": 1, "error_status": 429})
    assert sender().send(f"{url}/partner/ingest_data", envelope(), {"Idempotency-Key": "k"}).outcome == "RETRY"
    assert state.stats["processed"] == 0
    assert sender().send(f"{url}/partner/ingest_data", envelope(), {"Idempotency-Key": "k"}).outcome == "ACCEPTED"
    assert state.duplicates == []


def test_processed_then_hung_is_uncertain(stub):
    state, url = stub
    state.set_config({"timeout_next": 1})
    res = sender(timeout=0.3).send(f"{url}/partner/ingest_data", envelope(), {"Idempotency-Key": "k"})
    assert res.outcome == "UNCERTAIN" and res.error_code == "TIMEOUT" and state.stats["processed"] == 1


@pytest.mark.parametrize("mode,outcome", [("ack", "ACCEPTED"), ("nack", "REJECTED"), ("conflict", "REJECTED")])
def test_duplicates_are_logged_by_key_or_record_id(stub, mode, outcome):
    state, url = stub
    state.set_config({"duplicate_mode": mode})
    s = sender()
    assert s.send(f"{url}/partner/ingest_data", envelope(ids=("R1", "R2")), {"Idempotency-Key": "k1"}).outcome == "ACCEPTED"
    assert s.send(f"{url}/partner/ingest_data", envelope(ids=("R2",)), {"Idempotency-Key": "k2"}).outcome == outcome
    assert s.send(f"{url}/partner/ingest_data", envelope(ids=("R9",)), {"Idempotency-Key": "k1"}).outcome == outcome
    assert [d["first_seen_request"] for d in state.duplicates] == [1, 1]
    assert state.duplicates[0]["repeated_record_ids"] == ["R2"]


def test_control_api_config_reset_and_stats(stub):
    state, url = stub
    assert requests.post(f"{url}/_stub/config", json={"latency_ms": 5}, timeout=5).json()["latency_ms"] == 5
    assert requests.post(f"{url}/_stub/config", json={"nope": 1}, timeout=5).status_code == 400
    sender().send(f"{url}/partner/ingest_data", envelope(), {})
    assert requests.get(f"{url}/_stub/stats", timeout=5).json()["processed"] == 1
    assert len(requests.get(f"{url}/_stub/received", timeout=5).json()) == 1
    requests.post(f"{url}/_stub/reset", timeout=5)
    assert requests.get(f"{url}/_stub/stats", timeout=5).json()["requests"] == 0


def test_connection_refused_is_retriable():
    res = sender().send("http://127.0.0.1:9/partner/ingest_data", b"{}", {})
    assert res.outcome == "RETRY" and res.error_code in ("ECONNREFUSED", "TIMEOUT")


@pytest.mark.parametrize("status,body,outcome", [
    (200, {"header": {"status": "succ"}, "message": {"ack_status": "ACK"}}, "ACCEPTED"),
    (200, {"message": {"ack_status": "ACK"}}, "ACCEPTED"),
    (200, {"header": {"status": "rjct"}, "message": {"ack_status": "NACK"}}, "REJECTED"),
    (200, None, "UNCERTAIN"),
    (200, {"message": {"ack_status": "MAYBE"}}, "UNCERTAIN"),
    (400, None, "REJECTED"), (401, None, "FAILED"), (403, None, "FAILED"), (404, None, "FAILED"),
    (408, None, "RETRY"), (429, None, "RETRY"), (502, None, "RETRY"), (503, None, "RETRY"),
    (500, None, "UNCERTAIN"), (504, None, "UNCERTAIN"),
])
def test_classify(status, body, outcome):
    assert classify(status, body)[0] == outcome


def test_redact_removes_long_digit_runs():
    assert redact("NIN 12345678901 bad, code 42") == "NIN [redacted] bad, code 42"
    assert len(redact("x" * 500)) == 300


def test_pack_respects_household_and_byte_limits():
    sized = [(i, 400) for i in range(10)]
    assert [len(g) for g in pack(sized, 3, 10_000)] == [3, 3, 3, 1]
    assert [len(g) for g in pack(sized, 50, ENVELOPE_BYTES + 1000)] == [2, 2, 2, 2, 2]
