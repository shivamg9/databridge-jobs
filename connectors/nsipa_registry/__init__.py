"""NSIPA Registry connector: the OpenG2P NSR partner ingestion webhook (POST /partner/ingest_data).

Produces the same messages as the cct-databridge NSR integration: field mapping and value translations
(mapper.py + mapping.json), household grouping and checks, the envelope with the configured signature (payload.py),
size limits, and the classification of every answer (client.py).

Settings come from the destination row (control.destination.config, edited by a Platform Admin). The signature is a
secret: it is read from the Airflow connection named in config.auth.connection_id (its password), never stored in the
destination row and never logged.

DataBridge additions (not in the cct-databridge client): each message carries an `Idempotency-Key` header (the
delivery's key, batch ID + household content hashes; off with send_idempotency_header=false), and its message_id is
derived from that key, so every attempt and every rebuild of a delivery has the same ID.

Headers: with send_client_headers=true (default) a message carries Content-Type, Accept and User-Agent, as the
cct-databridge client does; with false it carries Content-Type only (the cct-databridge integration document), and the
HTTP library's own User-Agent, Accept and Accept-Encoding are removed too. The signature is always $.signature in the
JSON body, never a header.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from urllib.parse import urlencode, urlsplit

from .client import Result, Sender, classify  # noqa: F401
from .excerpt import response_excerpt
from .mapper import Household, Schema, build_household
from .payload import ENVELOPE_BYTES, build_envelope, message_bytes, message_id, pack
from .jsvalues import compact

TYPE = "nsipa_registry"
LOOPBACK = {"localhost", "127.0.0.1", "::1", "[::1]"}
_ID = re.compile(r"^[A-Za-z0-9_.-]{1,100}$")


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class Settings:
    url: str
    partner_id: str
    format: str
    households_per_message: int
    max_body_bytes: int
    max_members: int
    allow_synthetic: bool
    connect_timeout: float
    timeout: float
    keep_alive: bool
    idle_close_seconds: float
    rate_limit_per_minute: int
    max_retries: int
    retry_base_seconds: float
    retry_max_seconds: float
    send_idempotency_header: bool
    send_client_headers: bool
    response_excerpt_bytes: int
    pool_slots: int
    connection_id: str

    @classmethod
    def from_destination(cls, destination: dict) -> "Settings":
        cfg = destination.get("config") or {}
        base = (destination.get("endpoint") or "").rstrip("/")
        if not base:
            raise ConfigError("The destination has no endpoint.")
        parts = urlsplit(base)
        if parts.username or parts.password or parts.query or parts.fragment:
            raise ConfigError("The endpoint must be scheme://host[:port] only (no credentials, query or fragment).")
        if parts.scheme != "https" and not (parts.scheme == "http" and (cfg.get("allow_insecure_test_endpoint") or parts.hostname in LOOPBACK)):
            raise ConfigError("The endpoint must use https. Plain http is allowed only for a local stub (allow_insecure_test_endpoint).")
        ids = {k: str(cfg.get(k, d)) for k, d in (("data_model", "CCT_DATABRIDGE_INTAKE"),
                                                   ("register_id", "a0000000-0000-4000-8000-000000000002"),
                                                   ("intake_form_id", "c1000000-0000-4000-8000-000000000002"),
                                                   ("partner_id", "CCT_DATABRIDGE"))}
        for k, v in ids.items():
            if not _ID.match(v):
                raise ConfigError(f"NSIPA Registry {k} has unexpected characters.")
        query = urlencode({"data_model": ids["data_model"], "register_id": ids["register_id"], "intake_form_id": ids["intake_form_id"]})
        settings = cls(
            url=f"{base}{cfg.get('path', '/partner/ingest_data')}?{query}",
            partner_id=ids["partner_id"],
            format=str(cfg.get("format", "records")),
            households_per_message=int(cfg.get("households_per_message", 50)),
            max_body_bytes=int(cfg.get("max_body_bytes", 2 * 1024 * 1024)),
            max_members=int(cfg.get("max_members", 50)),
            allow_synthetic=bool(cfg.get("allow_synthetic", False)),
            connect_timeout=float(cfg.get("connect_timeout_seconds", 5)),
            timeout=float(cfg.get("timeout_seconds", 20)),
            keep_alive=bool(cfg.get("keep_alive", True)),
            idle_close_seconds=float(cfg.get("idle_close_seconds", 4)),
            rate_limit_per_minute=int(cfg.get("rate_limit_per_minute", 0)),
            max_retries=int(cfg.get("max_retries", 5)),
            retry_base_seconds=float(cfg.get("retry_base_seconds", 2)),
            retry_max_seconds=float(cfg.get("retry_max_seconds", 60)),
            send_idempotency_header=bool(cfg.get("send_idempotency_header", True)),
            send_client_headers=bool(cfg.get("send_client_headers", True)),
            response_excerpt_bytes=max(256, int(cfg.get("response_excerpt_bytes", 2048))),
            pool_slots=max(1, int(cfg.get("pool_slots", 4))),
            connection_id=str((cfg.get("auth") or {}).get("connection_id") or TYPE),
        )
        if settings.format not in ("records", "array"):
            raise ConfigError("format must be records or array (a message with one household is always single).")
        if settings.households_per_message < 1 or settings.max_body_bytes < ENVELOPE_BYTES * 2:
            raise ConfigError("households_per_message and max_body_bytes are too small.")
        if settings.retry_max_seconds < settings.retry_base_seconds:
            raise ConfigError("retry_max_seconds must be at least retry_base_seconds.")
        return settings


class Connector:
    """What the load step needs from a destination: build, size, pack, send, classify."""

    type = TYPE

    def __init__(self, destination: dict, schema_config: dict, signature: str):
        self.settings = Settings.from_destination(destination)
        if not signature:
            raise ConfigError(f"No signature: set the password of Airflow connection {self.settings.connection_id}.")
        self._signature = signature
        self.schema = Schema(schema_config)

    def __repr__(self) -> str:  # never the signature
        return f"<Connector {self.type} {self.settings.url}>"

    @classmethod
    def from_airflow(cls, destination: dict, schema_config: dict) -> "Connector":
        from airflow.sdk import BaseHook

        settings = Settings.from_destination(destination)
        return cls(destination, schema_config, BaseHook.get_connection(settings.connection_id).password or "")

    # ---- messages --------------------------------------------------------------------------------------------
    def build(self, serial: str, records: list[dict], now_ms: int) -> Household:
        return build_household(self.schema, serial, records, now_ms=now_ms, max_members=self.settings.max_members,
                               allow_synthetic=self.settings.allow_synthetic)

    def size(self, household: Household) -> int:
        return message_bytes(household.message)

    def fits_alone(self, size: int) -> bool:
        return size + ENVELOPE_BYTES <= self.settings.max_body_bytes

    def pack(self, sized: list[tuple[object, int]]) -> list[list]:
        return pack(sized, self.settings.households_per_message, self.settings.max_body_bytes)

    def format_for(self, household_count: int) -> str:
        return "single" if household_count == 1 else self.settings.format

    def message_id(self, timestamp_ms: int, idempotency_key: str) -> str:
        return message_id(timestamp_ms, idempotency_key)

    def body(self, messages: list[dict], fmt: str, msg_id: str, timestamp_ms: int) -> bytes:
        envelope = build_envelope(messages=messages, format=fmt, message_id=msg_id, timestamp_ms=timestamp_ms,
                                  partner_id=self.settings.partner_id, signature=self._signature)
        data = compact(envelope).encode("utf-8")
        if len(data) > self.settings.max_body_bytes:
            raise ConfigError(f"The message would be {len(data)} bytes; the limit is {self.settings.max_body_bytes}.")
        return data

    def headers(self, idempotency_key: str) -> dict:
        return {"Idempotency-Key": idempotency_key} if self.settings.send_idempotency_header else {}

    # ---- sending ---------------------------------------------------------------------------------------------
    def sender(self) -> Sender:
        s = self.settings
        # The rate limit is for the destination; each of the pool's parallel senders takes its share.
        interval = (60.0 / s.rate_limit_per_minute) * s.pool_slots if s.rate_limit_per_minute > 0 else 0.0
        return Sender(connect_timeout=s.connect_timeout, timeout=s.timeout, keep_alive=s.keep_alive,
                      idle_close_seconds=s.idle_close_seconds, min_interval=interval,
                      client_headers=s.send_client_headers)

    def send(self, sender: Sender, body: bytes, idempotency_key: str) -> Result:
        res = sender.send(self.settings.url, body, self.headers(idempotency_key))
        # What came back, redacted (no signature, no personal fields), for the attempt record; the raw body goes no further.
        res.response_excerpt = response_excerpt(res.raw, self._signature, self.settings.response_excerpt_bytes)
        res.raw = None
        return res
