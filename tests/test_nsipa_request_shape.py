"""The request the NSIPA Registry receives: the signature only in the JSON body ($.signature), the headers on the wire
for each header setting, and the URL with its query parameters. These are what the first real send must match
(cct-databridge docs/api/nsr-webhook-integration.md)."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from connectors.nsipa_registry import Connector
from connectors.nsipa_registry.mapper import build_household

from .golden.households import MAPPING_CONFIG, golden_set

SIGNATURE = "test-signature-not-secret"
ACK = {"header": {"status": "succ"}, "message": {"ack_status": "ACK", "correlation_id": "c-1"}}


@pytest.fixture
def capture():
    """A tiny server that records each request's raw headers and body, and answers with an ACK."""
    seen: list[dict] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            seen.append({"path": self.path, "headers": {k.lower(): v for k, v in self.headers.items()}, "body": body})
            out = json.dumps(ACK).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)

        def log_message(self, *a):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield seen, f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()


def connector(url, **config):
    dest = {"id": 1, "code": "nsipa-registry", "name": "NSIPA Registry", "connector_type": "nsipa_registry",
            "endpoint": url, "enabled": True, "config": {"timeout_seconds": 2, "connect_timeout_seconds": 1, **config}}
    return Connector(dest, MAPPING_CONFIG, SIGNATURE)


def one_body(c: Connector) -> bytes:
    serial, records = next((s, r) for s, r in golden_set(households=5) if s.startswith("GLD-HH"))
    h = c.build(serial, records, now_ms=1_766_000_000_000)
    assert not h.errors, h.errors
    return c.body([h.message], c.format_for(1), c.message_id(1_766_000_000_000, "key-1"), 1_766_000_000_000)


def send(c: Connector):
    s = c.sender()
    try:
        return c.send(s, one_body(c), "key-1")
    finally:
        s.close()


TRANSPORT = {"host", "content-length", "connection"}  # set by HTTP itself, as Node's client also does


def test_content_type_only_when_client_headers_and_idempotency_header_are_off(capture):
    seen, url = capture
    c = connector(url, send_client_headers=False, send_idempotency_header=False)
    assert send(c).outcome == "ACCEPTED"
    headers = seen[0]["headers"]
    assert set(headers) - TRANSPORT == {"content-type"}
    assert headers["content-type"] == "application/json"


def test_default_headers_are_the_cct_databridge_client_headers(capture):
    seen, url = capture
    c = connector(url)
    send(c)
    headers = seen[0]["headers"]
    assert set(headers) - TRANSPORT == {"content-type", "accept", "user-agent", "idempotency-key"}
    assert headers["user-agent"] == "CCT-DataBridge-NSR-Webhook" and headers["accept"] == "application/json"
    assert headers["idempotency-key"] == "key-1"


@pytest.mark.parametrize("client_headers", [True, False])
def test_the_signature_is_in_the_body_and_never_in_a_header(capture, client_headers):
    seen, url = capture
    c = connector(url, send_client_headers=client_headers)
    send(c)
    req = seen[0]
    assert json.loads(req["body"])["signature"] == SIGNATURE
    assert not any(SIGNATURE in v for v in req["headers"].values())
    assert SIGNATURE not in req["path"]


def test_envelope_url_and_query_match_the_specification(capture):
    seen, url = capture
    c = connector(url, send_client_headers=False, send_idempotency_header=False)
    send(c)
    req = seen[0]
    assert req["path"] == ("/partner/ingest_data?data_model=CCT_DATABRIDGE_INTAKE"
                           "&register_id=a0000000-0000-4000-8000-000000000002"
                           "&intake_form_id=c1000000-0000-4000-8000-000000000002")
    body = json.loads(req["body"])
    assert list(body) == ["header", "signature", "message"]
    assert list(body["header"]) == ["message_id", "sender_id", "timestamp"]
    assert body["header"]["sender_id"] == "CCT_DATABRIDGE"
    assert body["header"]["message_id"].startswith("CCTDB-1766000000000-")
    assert body["header"]["timestamp"] == "2025-12-17T19:33:20Z"


def test_the_idempotency_key_stays_in_the_delivery_when_the_header_is_off():
    c = connector("https://registry.example", send_idempotency_header=False)
    assert c.headers("key-1") == {}
    # The message_id still comes from the key, so every attempt of a delivery has the same ID.
    assert c.message_id(1, "key-1") == c.message_id(1, "key-1") != c.message_id(1, "key-2")


def test_synthetic_refusal_names_the_databridge_setting():
    serial, records = next((s, r) for s, r in golden_set(households=5) if s.startswith("GLD-HH"))
    records = [{**r, "synthetic": True} for r in records]
    h = build_household(connector("https://registry.example").schema, serial, records, now_ms=1, max_members=50,
                        allow_synthetic=False)
    msgs = [e["message"] for e in h.errors if e["code"] == "SYNTHETIC_NOT_ALLOWED"]
    assert msgs and "NSIPA_REGISTRY_ALLOW_SYNTHETIC=true" in msgs[0] and "NSR_WEBHOOK" not in msgs[0]
