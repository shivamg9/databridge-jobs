"""HTTP client for the NSIPA Registry partner ingestion endpoint, and the meaning of every answer.

One rule decides retries: send again automatically only when the request certainly was not processed. Anything that
may have reached the registry is UNCERTAIN and waits for a person (CONFIRMATION_PENDING), because a blind resend
could create a household twice.

  ACCEPTED   2xx with ack_status ACK (and header.status "succ" if present)
  REJECTED   2xx with NACK/ERR or another status; 4xx other than 401/403/404/408/429
  RETRY      connection refused, DNS failure, connect timeout; 408, 429, 502, 503
  UNCERTAIN  timeout or connection lost after the request was sent; 500, 504 and other 5xx; 2xx without a readable ack
  FAILED     401, 403, 404, TLS and certificate errors (configuration faults)
"""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass, field

import requests
from requests.adapters import HTTPAdapter
from urllib3.util import SKIP_HEADER

MAX_RESPONSE = 1024 * 1024
USER_AGENT = "CCT-DataBridge-NSR-Webhook"
_DIGITS = re.compile(r"\d{6,}")


def redact(s) -> str | None:
    """Reason text from the registry is stored, never logged, with long digit runs (IDs, NINs) removed."""
    return None if s is None else _DIGITS.sub("[redacted]", str(s))[:300]


@dataclass
class Result:
    outcome: str
    reason: str
    http_status: int | None = None
    ack: dict | None = None
    duration_ms: int = 0
    error_code: str | None = None
    extra: dict = field(default_factory=dict)
    raw: bytes | None = field(default=None, repr=False)  # the answer's body (up to MAX_RESPONSE); never stored or logged
    response_excerpt: str | None = None  # redacted by the connector (excerpt.py); stored with the attempt


def classify(status: int, body) -> tuple[str, str, dict | None]:
    ack = None
    if isinstance(body, dict):
        header = body.get("header") if isinstance(body.get("header"), dict) else {}
        message = body.get("message") if isinstance(body.get("message"), dict) else {}
        error = message.get("error")
        if isinstance(error, dict):
            error = error.get("message") or error.get("code") or json.dumps(error, separators=(",", ":"))
        ack = {
            "action": header.get("action"), "status": header.get("status"),
            "status_reason_code": redact(header.get("status_reason_code")),
            "status_reason_message": redact(header.get("status_reason_message")),
            "ack_status": message.get("ack_status"),
            "correlation_id": str(message["correlation_id"])[:100] if message.get("correlation_id") else None,
            "error": redact(error) if error else None,
            "response_message_id": str(header["message_id"])[:100] if header.get("message_id") else None,
        }
    if 200 <= status < 300:
        if not ack:
            return "UNCERTAIN", "NSIPA Registry answered 2xx without a readable acknowledgement", ack
        if ack["ack_status"] == "ACK" and ack["status"] in (None, "succ"):
            return "ACCEPTED", "NSIPA Registry acknowledged the message", ack
        if ack["ack_status"] in ("NACK", "ERR") or (ack["status"] and ack["status"] != "succ"):
            return "REJECTED", "NSIPA Registry returned a negative acknowledgement", ack
        return "UNCERTAIN", "NSIPA Registry answered 2xx with an unrecognised acknowledgement", ack
    if status in (401, 403):
        return "FAILED", f"NSIPA Registry refused the sender (HTTP {status}); check partner registration and signature", ack
    if status == 404:
        return "FAILED", "NSIPA Registry endpoint not found (HTTP 404); check the base URL and data model", ack
    if status in (408, 429, 502, 503):
        return "RETRY", f"NSIPA Registry is temporarily unavailable (HTTP {status})", ack
    if 400 <= status < 500:
        return "REJECTED", f"NSIPA Registry rejected the message (HTTP {status})", ack
    return "UNCERTAIN", f"NSIPA Registry failed while handling the message (HTTP {status}); it may or may not have been ingested", ack


def _not_sent(exc: BaseException) -> str | None:
    """The error code when the request certainly never left (no connection was made), else None."""
    seen = set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        name = type(exc).__name__
        if name in ("NewConnectionError", "NameResolutionError", "ConnectTimeoutError", "ConnectionRefusedError", "gaierror"):
            return {"NameResolutionError": "ENOTFOUND", "gaierror": "ENOTFOUND", "ConnectTimeoutError": "TIMEOUT"}.get(name, "ECONNREFUSED")
        exc = exc.__cause__ or exc.__context__ or (exc.args[0] if exc.args and isinstance(exc.args[0], BaseException) else None)
        if exc is None:
            break
        reason = getattr(exc, "reason", None)
        if isinstance(reason, BaseException):
            exc = reason
    return None


class Sender:
    """One HTTP keep-alive connection per send task. A connection idle longer than idle_close_seconds is closed
    before the next message, so a message is never written to a connection the far end is just closing."""

    def __init__(self, *, connect_timeout: float, timeout: float, keep_alive: bool = True, idle_close_seconds: float = 4,
                 min_interval: float = 0.0, session_factory=requests.Session, clock=time.monotonic, sleep=time.sleep,
                 client_headers: bool = True):
        self.connect_timeout, self.timeout = connect_timeout, timeout
        self.keep_alive, self.idle_close = keep_alive, idle_close_seconds
        self.min_interval = min_interval
        self.client_headers = client_headers
        self._factory, self._clock, self._sleep = session_factory, clock, sleep
        self._session, self._last_used, self._last_sent = None, 0.0, None

    def _session_now(self):
        now = self._clock()
        if self._session is not None and (not self.keep_alive or now - self._last_used > self.idle_close):
            self.close()
        if self._session is None:
            self._session = self._factory()
            adapter = HTTPAdapter(pool_connections=1, pool_maxsize=1, max_retries=0)
            self._session.mount("http://", adapter)
            self._session.mount("https://", adapter)
        return self._session

    def close(self):
        if self._session is not None:
            self._session.close()
        self._session = None

    def base_headers(self) -> dict:
        """The headers of every message, as the cct-databridge client sends them; without client headers only
        Content-Type. None and urllib3's SKIP_HEADER remove headers the HTTP libraries would add on their own
        (Accept-Encoding, which the cct-databridge client never sent, and User-Agent and Accept)."""
        if self.client_headers:
            return {"Content-Type": "application/json", "Accept": "application/json", "User-Agent": USER_AGENT,
                    "Accept-Encoding": SKIP_HEADER}
        return {"Content-Type": "application/json", "Accept": None, "User-Agent": SKIP_HEADER, "Accept-Encoding": SKIP_HEADER}

    def send(self, url: str, body: bytes, headers: dict) -> Result:
        if self.min_interval and self._last_sent is not None:  # optional rate limit
            wait = self._last_sent + self.min_interval - self._clock()
            if wait > 0:
                self._sleep(wait)
        session = self._session_now()
        self._last_sent = self._clock()
        started = time.monotonic()
        all_headers = {**self.base_headers(), **headers}
        if not self.keep_alive:
            all_headers["Connection"] = "close"

        def done(outcome, reason, **more):
            return Result(outcome=outcome, reason=reason, duration_ms=int((time.monotonic() - started) * 1000), **more)

        try:
            response = session.post(url, data=body, headers=all_headers, timeout=(self.connect_timeout, self.timeout), stream=True)
        except requests.exceptions.SSLError as e:
            self.close()
            return done("FAILED", f"TLS failure talking to NSIPA Registry ({type(e).__name__})", error_code="TLS")
        except requests.exceptions.ConnectTimeout:
            self.close()
            return done("RETRY", f"No answer from NSIPA Registry within {int(self.connect_timeout * 1000)} ms", error_code="TIMEOUT")
        except requests.exceptions.ReadTimeout:
            self.close()
            return done("UNCERTAIN", f"No answer from NSIPA Registry within {int(self.timeout * 1000)} ms; "
                                     "the message may have been received", error_code="TIMEOUT")
        except requests.exceptions.ConnectionError as e:
            self.close()
            code = _not_sent(e)
            if code:
                return done("RETRY", f"Could not reach NSIPA Registry ({code})", error_code=code)
            return done("UNCERTAIN", "The connection to NSIPA Registry failed after the message was sent", error_code="ECONNRESET")
        try:
            raw = response.raw.read(MAX_RESPONSE + 1, decode_content=True)
        except Exception:  # noqa: BLE001 - the answer was cut off after the request was processed (or not)
            self.close()
            return done("UNCERTAIN", "The NSIPA Registry response was cut off", http_status=response.status_code)
        finally:
            self._last_used = self._clock()
        try:
            parsed = json.loads(raw[:MAX_RESPONSE].decode("utf-8"))
        except ValueError:
            parsed = None
        outcome, reason, ack = classify(response.status_code, parsed)
        return done(outcome, reason, http_status=response.status_code, ack=ack, raw=raw[:MAX_RESPONSE])
