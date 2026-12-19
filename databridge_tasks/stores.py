"""Connections to the DataBridge database (record schemas only) and the file store, from Airflow connections.

- `databridge_db` (postgres): role jobs_rw, which reaches landing, staging, rejects and loaded, never control.
- `databridge_filestore` (aws): read-only credentials for the uploads bucket; extra.endpoint_url points at MinIO.

Both are set as AIRFLOW_CONN_* environment variables from .env (see .env.example). SQLAlchemy Core with psycopg 3.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Any

from sqlalchemy import Column, DateTime, Integer, MetaData, String, Table, Uuid, create_engine, func
from sqlalchemy.dialects.postgresql import JSONB

DB_CONN_ID = "databridge_db"
FILESTORE_CONN_ID = "databridge_filestore"

metadata = MetaData()
J = JSONB()
BATCH = Uuid(as_uuid=False)

raw_row = Table(
    "raw_row", metadata,
    Column("batch_id", BATCH, primary_key=True), Column("row_no", Integer, primary_key=True),
    Column("raw", J), Column("file_checksum", String), Column("received_at", DateTime(timezone=True), server_default=func.now()),
    schema="landing",
)
work_row = Table(
    "work_row", metadata,
    Column("batch_id", BATCH, primary_key=True), Column("row_no", Integer, primary_key=True),
    Column("serial", String), Column("status", String), Column("issues", J), Column("warnings", J), Column("record", J),
    Column("primary_key", String), Column("fallback_key", String),
    schema="staging",
)
staged_household = Table(
    "household", metadata,
    Column("batch_id", BATCH, primary_key=True), Column("serial", String, primary_key=True),
    Column("name", String), Column("member_count", Integer), Column("content_hash", String), Column("idempotency_key", String),
    Column("status", String), Column("created_at", DateTime(timezone=True), server_default=func.now()),
    schema="staging",
)
staged_member = Table(
    "member", metadata,
    Column("batch_id", BATCH, primary_key=True), Column("row_no", Integer, primary_key=True),
    Column("serial", String), Column("record", J), Column("content_hash", String),
    schema="staging",
)
rejected_household = Table(
    "household", metadata,
    Column("batch_id", BATCH, primary_key=True), Column("serial", String, primary_key=True),
    Column("reason", String), Column("row_count", Integer), Column("failed_rows", Integer),
    Column("created_at", DateTime(timezone=True), server_default=func.now()),
    schema="rejects",
)
rejected_row = Table(
    "row", metadata,
    Column("batch_id", BATCH, primary_key=True), Column("row_no", Integer, primary_key=True),
    Column("serial", String), Column("outcome", String), Column("issues", J), Column("duplicate_of_row", Integer), Column("raw", J),
    Column("created_at", DateTime(timezone=True), server_default=func.now()),
    schema="rejects",
)

loaded_record = Table(
    "record", metadata,
    Column("batch_id", BATCH, primary_key=True), Column("row_no", Integer, primary_key=True),
    Column("serial", String), Column("internal_record_id", String), Column("destination_id", Integer),
    Column("delivery_id", Uuid(as_uuid=False)), Column("idempotency_key", String), Column("correlation_id", String),
    Column("loaded_at", DateTime(timezone=True), server_default=func.now()),
    schema="loaded",
)


def _connection(conn_id: str):
    from airflow.sdk import BaseHook

    return BaseHook.get_connection(conn_id)


@lru_cache(maxsize=1)
def db_engine(pool_size: int = 2, max_overflow: int = 2, connect_timeout: int = 10):
    c = _connection(DB_CONN_ID)
    extra = c.extra_dejson or {}
    from sqlalchemy.engine import URL

    url = URL.create("postgresql+psycopg", username=c.login, password=c.password, host=c.host, port=c.port or 5432,
                     database=c.schema or extra.get("database"))
    return create_engine(url, pool_size=int(extra.get("pool_size", pool_size)), max_overflow=int(extra.get("max_overflow", max_overflow)),
                         pool_pre_ping=True, connect_args={"connect_timeout": int(extra.get("connect_timeout", connect_timeout)),
                                                           "application_name": "databridge-jobs"})


@lru_cache(maxsize=1)
def filestore() -> tuple[Any, str]:
    """(boto3 S3 client, bucket)."""
    import boto3
    from botocore.config import Config

    c = _connection(FILESTORE_CONN_ID)
    extra = c.extra_dejson or {}
    client = boto3.client(
        "s3", endpoint_url=extra.get("endpoint_url"), aws_access_key_id=c.login, aws_secret_access_key=c.password,
        region_name=extra.get("region_name", "us-east-1"),
        config=Config(connect_timeout=int(extra.get("connect_timeout", 5)), read_timeout=int(extra.get("read_timeout", 60)),
                      retries={"max_attempts": int(extra.get("retries", 3)), "mode": "standard"}, s3={"addressing_style": "path"}),
    )
    return client, extra["bucket"]


def open_object(key: str):
    """A streaming body for one stored file (read in pieces, never whole)."""
    client, bucket = filestore()
    return client.get_object(Bucket=bucket, Key=key)["Body"]
