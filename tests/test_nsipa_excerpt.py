"""The redacted excerpt of each NSIPA Registry answer: no signature, no personal fields, at most the configured size."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from connectors.nsipa_registry import Connector
from connectors.nsipa_registry.excerpt import CUT, REDACTED, response_excerpt

from .golden.households import MAPPING_CONFIG
from .test_nsipa_request_shape import one_body

SIG = "s3cret-signature-xyz"


def test_ack_fields_stay_and_everything_else_is_redacted():
    raw = json.dumps({
        "header": {"message_id": "M-1", "action": "ack", "status": "succ", "status_reason_message": f"sig {SIG} ok",
                   "timestamp": "2026-12-21T10:00:00Z"},
        "message": {"ack_status": "ACK", "correlation_id": "c-1",
                    "records": [{"surname": "Bello", "nin": "99123456789", "household_members": [{"first_name": "Ada"}]}]},
        "signature": SIG, "contact": "ops@example.org",
    }).encode()
    out = json.loads(response_excerpt(raw, SIG))
    assert out["header"]["status"] == "succ" and out["header"]["message_id"] == "M-1"
    assert out["message"]["ack_status"] == "ACK" and out["message"]["correlation_id"] == "c-1"
    assert out["header"]["status_reason_message"] == f"sig {REDACTED} ok"
    rec = out["message"]["records"][0]
    assert rec["surname"] == REDACTED and rec["nin"] == REDACTED and rec["household_members"][0]["first_name"] == REDACTED
    assert out["signature"] == REDACTED and out["contact"] == REDACTED
    text = response_excerpt(raw, SIG)
    assert SIG not in text and "Bello" not in text and "99123456789" not in text and "ops@example.org" not in text


def test_kept_text_masks_digit_runs_and_emails():
    raw = json.dumps({"message": {"error": "NIN 99123456789 already used by a@b.co"}}).encode()
    assert json.loads(response_excerpt(raw, SIG))["message"]["error"] == f"NIN {REDACTED} already used by {REDACTED}"


def test_a_non_json_answer_is_kept_as_cleaned_text():
    raw = f"<html>\n <h1>502 Bad Gateway</h1> {SIG} 08031234567 </html>".encode()
    assert response_excerpt(raw, SIG) == f"<html> <h1>502 Bad Gateway</h1> {REDACTED} {REDACTED} </html>"


def test_a_bare_list_or_value_is_redacted():
    assert response_excerpt(b'["Bello", 99123456789]', SIG) == f'["{REDACTED}","{REDACTED}"]'


@pytest.mark.parametrize("limit", [256, 2048])
def test_the_excerpt_is_at_most_the_limit_and_marked_when_cut(limit):
    raw = ("<p>" + "é" * 5000 + "</p>").encode()
    out = response_excerpt(raw, SIG, limit)
    assert len(out.encode("utf-8")) <= limit and out.endswith(CUT)


def test_no_body_no_excerpt():
    assert response_excerpt(None, SIG) is None


def test_the_connector_attaches_the_excerpt_and_drops_the_raw_body():
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            out = json.dumps({"header": {"status": "succ"}, "message": {"ack_status": "ACK", "correlation_id": "c-7"},
                              "echo": body}).encode()  # a registry that echoes the request: signature and records
            self.send_response(200)
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)

        def log_message(self, *a):
            pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        dest = {"id": 1, "connector_type": "nsipa_registry", "endpoint": f"http://127.0.0.1:{srv.server_address[1]}",
                "config": {"timeout_seconds": 2, "connect_timeout_seconds": 1, "response_excerpt_bytes": 512}}
        c = Connector(dest, MAPPING_CONFIG, SIG)
        s = c.sender()
        res = c.send(s, one_body(c), "key-1")
        s.close()
    finally:
        srv.shutdown()
    assert res.outcome == "ACCEPTED" and res.raw is None
    assert res.response_excerpt and len(res.response_excerpt.encode()) <= 512
    assert SIG not in res.response_excerpt and '"ack_status":"ACK"' in res.response_excerpt
    assert '"echo":{"header"' in res.response_excerpt  # the shape is visible, the values are not


def test_correlation_id_and_timestamp_keep_their_digits_but_not_the_signature_or_emails():
    # The answer the TEST registry gave on 2026-12-21: digit masking had cut its correlation ID and timestamp.
    raw = json.dumps({"message": {
        "ack_status": "ACK", "timestamp": "2026-12-21T06:36:36.123456Z",
        "error": {"code": "", "message": "ref 99123456789"},
        "correlation_id": "67f064672f4345ac9cae17f797e87fe0",
        "nested": {"correlation_id": f"{SIG}-a@b.co"},
    }}).encode()
    out = json.loads(response_excerpt(raw, SIG))["message"]
    assert out["correlation_id"] == "67f064672f4345ac9cae17f797e87fe0"
    assert out["timestamp"] == "2026-12-21T06:36:36.123456Z"
    assert out["error"]["message"] == f"ref {REDACTED}"  # other kept values are still masked
    assert out["nested"] == {"correlation_id": REDACTED}  # under a key outside KEEP, every value is hidden
    assert response_excerpt(json.dumps({"correlation_id": f"{SIG} a@b.co"}).encode(), SIG) == \
        json.dumps({"correlation_id": f"{REDACTED} {REDACTED}"}, separators=(",", ":"))
