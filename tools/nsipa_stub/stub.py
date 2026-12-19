"""A local stand-in for the NSIPA Registry partner ingestion endpoint, for tests and demos only.

POST /partner/ingest_data   the OpenG2P envelope {header, signature, message}; single, records or array
                            answers like the registry: 200 {header: {status: succ}, message: {ack_status: ACK, correlation_id}}

Behaviour (environment variables at start, or POST /_stub/config at run time; JSON keys in brackets):
  STUB_LATENCY_MS [latency_ms]            delay before answering                                  default 0
  STUB_LATENCY_JITTER_MS [jitter_ms]      plus a random delay up to this                          default 0
  STUB_ERROR_RATE [error_rate]            share of requests answered error_status BEFORE they are processed (0..1)
                                                                                                  default 0
  STUB_ERROR_STATUS [error_status]        the status for those errors (503 and 429 are retried by the client)
                                                                                                  default 503
  STUB_TIMEOUT_RATE [timeout_rate]        share of requests processed and then left without an answer for hang_seconds
                                          (the client times out after the registry has the message) default 0
  [timeout_next]                          the next N requests are processed and then hang (run-time only)
  [error_next]                            the next N requests get error_status before processing (run-time only)
  STUB_HANG_SECONDS [hang_seconds]        how long a hanging request waits before answering       default 30
  STUB_DUPLICATE_MODE [duplicate_mode]    the answer to a message already processed: ack (registry ignores it),
                                          nack (NACK "duplicate") or conflict (HTTP 409)           default ack
  STUB_REJECT_SERIALS [reject_serials]    household serials answered NACK (comma separated)        default none
  STUB_SIGNATURE                          the expected envelope signature; empty = not checked    default empty
  STUB_RECORD_PATH                        JSON-lines file of everything received                  default none
  STUB_SEED [seed]                        random seed, so error patterns repeat                    default none
  STUB_PORT                               listen port                                             default 8090

Every request is recorded (the signature is replaced by "[checked]"). A message counts as a duplicate when its
Idempotency-Key header, or the internal_record_id of one of its households, was already processed; duplicates are
listed at GET /_stub/duplicates and must stay empty for a correct sender.

Control: GET /_stub/stats, GET /_stub/received[?limit=n], GET /_stub/duplicates, GET|POST /_stub/config,
POST /_stub/reset (forgets everything received, keeps the config).

Standard library only: python stub.py
"""

from __future__ import annotations

import hmac
import json
import os
import random
import threading
import time
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

INGEST_PATH = "/partner/ingest_data"
MAX_BODY = 64 * 1024 * 1024
RUNTIME_KEYS = {"latency_ms": float, "jitter_ms": float, "error_rate": float, "error_status": int, "timeout_rate": float,
                "timeout_next": int, "error_next": int, "hang_seconds": float, "duplicate_mode": str,
                "reject_serials": list, "seed": int}


def _env(name: str, default, cast):
    raw = os.environ.get(name)
    return default if raw in (None, "") else cast(raw)


def default_config() -> dict:
    return {
        "latency_ms": _env("STUB_LATENCY_MS", 0.0, float),
        "jitter_ms": _env("STUB_LATENCY_JITTER_MS", 0.0, float),
        "error_rate": _env("STUB_ERROR_RATE", 0.0, float),
        "error_status": _env("STUB_ERROR_STATUS", 503, int),
        "timeout_rate": _env("STUB_TIMEOUT_RATE", 0.0, float),
        "timeout_next": 0,
        "error_next": 0,
        "hang_seconds": _env("STUB_HANG_SECONDS", 30.0, float),
        "duplicate_mode": _env("STUB_DUPLICATE_MODE", "ack", str),
        "reject_serials": [s for s in _env("STUB_REJECT_SERIALS", "", str).split(",") if s],
        "seed": _env("STUB_SEED", None, int),
    }


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def households_of(envelope: dict) -> list[dict]:
    message = envelope.get("message")
    if isinstance(message, dict) and isinstance(message.get("records"), list):
        return [h for h in message["records"] if isinstance(h, dict)]
    if isinstance(message, list):
        return [h for h in message if isinstance(h, dict)]
    return [message] if isinstance(message, dict) else []


class State:
    def __init__(self, signature: str = "", record_path: str | None = None, config: dict | None = None):
        self.lock = threading.Lock()
        self.signature = signature
        self.record_path = record_path
        self.config = config or default_config()
        self.rand = random.Random(self.config.get("seed"))
        self.reset()

    def reset(self) -> None:
        with getattr(self, "lock", threading.Lock()):
            self.received: list[dict] = []
            self.duplicates: list[dict] = []
            self.keys: dict[str, int] = {}
            self.record_ids: dict[str, int] = {}
            self.stats = {"requests": 0, "processed": 0, "households": 0, "members": 0, "errors_before_processing": 0,
                          "hung": 0, "rejected": 0, "unauthorised": 0, "bad_requests": 0, "duplicates": 0}

    def set_config(self, changes: dict) -> dict:
        with self.lock:
            for k, v in changes.items():
                if k not in RUNTIME_KEYS:
                    raise ValueError(f"unknown setting {k}")
                if k == "reject_serials":
                    v = [str(s) for s in (v if isinstance(v, list) else str(v).split(",")) if s]
                elif v is not None:
                    v = RUNTIME_KEYS[k](v)
                self.config[k] = v
            if self.config["duplicate_mode"] not in ("ack", "nack", "conflict"):
                raise ValueError("duplicate_mode must be ack, nack or conflict")
            if "seed" in changes:
                self.rand = random.Random(self.config["seed"])
            return dict(self.config)

    def record(self, entry: dict) -> None:
        self.received.append(entry)
        if self.record_path:
            os.makedirs(os.path.dirname(self.record_path) or ".", exist_ok=True)
            with open(self.record_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(entry, separators=(",", ":"), ensure_ascii=False) + "\n")

    def handle(self, headers: dict, query: dict, raw: bytes) -> tuple[int, dict, float]:
        """(status, body, seconds to wait before answering). Thread-safe."""
        with self.lock:
            cfg = self.config
            n = self.stats["requests"] = self.stats["requests"] + 1
            entry = {"n": n, "at": _now(), "query": query, "idempotency_key": headers.get("idempotency-key"),
                     "user_agent": headers.get("user-agent"), "bytes": len(raw)}
            delay = (cfg["latency_ms"] + self.rand.random() * cfg["jitter_ms"]) / 1000
            # Failures before the message is processed: the registry never saw it.
            if cfg["error_next"] > 0 or (cfg["error_rate"] and self.rand.random() < cfg["error_rate"]):
                cfg["error_next"] = max(0, cfg["error_next"] - 1)
                self.stats["errors_before_processing"] += 1
                self.record({**entry, "outcome": f"error_{cfg['error_status']}"})
                return cfg["error_status"], {"error": "temporarily unavailable"}, delay
            try:
                envelope = json.loads(raw.decode("utf-8"))
                header = envelope["header"]
                msg_id = str(header["message_id"])
            except (ValueError, KeyError, TypeError):
                self.stats["bad_requests"] += 1
                self.record({**entry, "outcome": "bad_request"})
                return 400, {"error": "unreadable envelope"}, delay
            if self.signature and not hmac.compare_digest(str(envelope.get("signature") or ""), self.signature):
                self.stats["unauthorised"] += 1
                self.record({**entry, "message_id": msg_id, "outcome": "unauthorised"})
                return 401, {"error": "invalid signature"}, delay
            households = households_of(envelope)
            ids = [str(h.get("internal_record_id") or "") for h in households]
            serials = [str(h.get("nsr_household_serial") or "") for h in households]
            key = entry["idempotency_key"]
            repeat_of = self.keys.get(key) if key else None
            repeated_ids = [i for i in ids if i and i in self.record_ids]
            entry.update({"message_id": msg_id, "timestamp": header.get("timestamp"), "sender_id": header.get("sender_id"),
                          "households": len(households), "members": sum(len(h.get("household_members") or []) for h in households),
                          "serials": serials, "signature": "[checked]" if self.signature else "[not checked]"})
            correlation = str(uuid.uuid4())
            ack = {"header": {"version": "1.0.0", "message_id": f"STUB-{n}", "message_ts": _now(), "action": "on-ingest",
                              "status": "succ"}, "message": {"ack_status": "ACK", "correlation_id": correlation}}
            if repeat_of is not None or repeated_ids:
                self.stats["duplicates"] += 1
                self.duplicates.append({"n": n, "at": entry["at"], "message_id": msg_id, "idempotency_key": key,
                                        "first_seen_request": repeat_of if repeat_of is not None else self.record_ids[repeated_ids[0]],
                                        "repeated_record_ids": repeated_ids[:20]})
                mode = cfg["duplicate_mode"]
                self.record({**entry, "outcome": f"duplicate_{mode}"})
                if mode == "conflict":
                    return 409, {"error": "duplicate message"}, delay
                if mode == "nack":
                    ack["header"]["status"] = "rjct"
                    ack["message"] = {"ack_status": "NACK", "error": {"code": "duplicate", "message": "duplicate message"}}
                return 200, ack, delay
            rejected = [s for s in serials if s in set(cfg["reject_serials"])]
            if rejected:
                self.stats["rejected"] += 1
                self.record({**entry, "outcome": "nack"})
                ack["header"]["status"] = "rjct"
                ack["message"] = {"ack_status": "NACK", "error": {"code": "invalid_household", "message": "household refused by stub"}}
                return 200, ack, delay
            # Processed: from here the registry has the message.
            if key:
                self.keys[key] = n
            for i in ids:
                if i:
                    self.record_ids[i] = n
            self.stats["processed"] += 1
            self.stats["households"] += len(households)
            self.stats["members"] += entry["members"]
            hang = cfg["timeout_next"] > 0 or (cfg["timeout_rate"] and self.rand.random() < cfg["timeout_rate"])
            if hang:
                cfg["timeout_next"] = max(0, cfg["timeout_next"] - 1)
                self.stats["hung"] += 1
                delay += cfg["hang_seconds"]
            self.record({**entry, "outcome": "processed_then_hung" if hang else "ack", "correlation_id": correlation})
            return 200, ack, delay


def make_handler(state: State):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"  # keep-alive
        server_version = "NSIPA-Registry-Stub/1"

        def log_message(self, fmt, *args):  # one short line per request, no bodies
            print(f"{self.address_string()} {fmt % args}", flush=True)

        def _send(self, status: int, body) -> None:
            data = json.dumps(body, separators=(",", ":")).encode("utf-8")
            try:
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError):
                self.close_connection = True

        def _body(self) -> bytes | None:
            length = int(self.headers.get("Content-Length") or 0)
            if length > MAX_BODY:
                self._send(413, {"error": "too large"})
                return None
            return self.rfile.read(length) if length else b""

        def do_GET(self):
            url = urlsplit(self.path)
            q = parse_qs(url.query)
            with state.lock:
                if url.path == "/_stub/stats":
                    return self._send(200, {**state.stats, "duplicates_logged": len(state.duplicates)})
                if url.path == "/_stub/received":
                    limit = int(q.get("limit", ["0"])[0] or 0)
                    return self._send(200, state.received[-limit:] if limit else state.received)
                if url.path == "/_stub/duplicates":
                    return self._send(200, state.duplicates)
                if url.path == "/_stub/config":
                    return self._send(200, state.config)
                if url.path == "/_stub/health":
                    return self._send(200, {"ok": True})
            self._send(404, {"error": "not found"})

        def do_POST(self):
            url = urlsplit(self.path)
            raw = self._body()
            if raw is None:
                return
            if url.path == "/_stub/reset":
                state.reset()
                return self._send(200, {"reset": True})
            if url.path == "/_stub/config":
                try:
                    return self._send(200, state.set_config(json.loads(raw or b"{}")))
                except (ValueError, TypeError) as e:
                    return self._send(400, {"error": str(e)})
            if url.path != INGEST_PATH:
                return self._send(404, {"error": "not found"})
            headers = {k.lower(): v for k, v in self.headers.items()}
            query = {k: v[0] for k, v in parse_qs(url.query).items()}
            status, body, wait = state.handle(headers, query, raw)
            if wait > 0:
                time.sleep(wait)
            self._send(status, body)

    return Handler


def serve(port: int, state: State) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer(("0.0.0.0", port), make_handler(state))
    server.daemon_threads = True
    return server


def main() -> None:
    state = State(signature=os.environ.get("STUB_SIGNATURE", ""), record_path=os.environ.get("STUB_RECORD_PATH") or None)
    port = _env("STUB_PORT", 8090, int)
    print(f"NSIPA Registry stub on :{port} (signature {'checked' if state.signature else 'not checked'})", flush=True)
    serve(port, state).serve_forever()


if __name__ == "__main__":
    main()
