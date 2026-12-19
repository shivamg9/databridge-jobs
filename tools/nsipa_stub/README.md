# NSIPA Registry stub

A local stand-in for the NSIPA Registry partner ingestion endpoint (`POST /partner/ingest_data`), for tests and demos.
It never runs against real data in production. It uses only the Python standard library.

## Run it

```
docker compose --profile stub up -d nsipa-stub     # on the databridge network as http://nsipa-stub:8090
python tools/nsipa_stub/stub.py                    # or directly, on :8090
```

To point databridge-be's "NSIPA Registry" destination at the stub, set `NSIPA_REGISTRY_ENDPOINT=http://nsipa-stub:8090`
and `NSIPA_REGISTRY_INSECURE_TEST_ENDPOINT=true` in databridge-be's `.env`.

Set `NSIPA_STUB_SIGNATURE` in this repo's `.env` to the password of the `AIRFLOW_CONN_NSIPA_REGISTRY` connection.
The stub then refuses (401) any envelope that carries a different signature.

## Behaviour

Each setting comes from an environment variable when the stub starts, or from `POST /_stub/config` while it runs (the JSON key):

| Variable (JSON key) | Meaning | Default |
| --- | --- | --- |
| `STUB_LATENCY_MS` (`latency_ms`) | Delay before every answer | 0 |
| `STUB_LATENCY_JITTER_MS` (`jitter_ms`) | Plus a random delay of up to this | 0 |
| `STUB_ERROR_RATE` (`error_rate`) | Share of requests that get `error_status` *before* they are processed (0 to 1) | 0 |
| `STUB_ERROR_STATUS` (`error_status`) | Status for those errors (503 and 429 are retried by DataBridge) | 503 |
| (`error_next`) | The next N requests get `error_status` | 0 |
| `STUB_TIMEOUT_RATE` (`timeout_rate`) | Share of requests that are processed and then left unanswered for `hang_seconds` | 0 |
| (`timeout_next`) | The next N requests are processed, then hang | 0 |
| `STUB_HANG_SECONDS` (`hang_seconds`) | How long a hanging request waits before it answers | 30 |
| `STUB_DUPLICATE_MODE` (`duplicate_mode`) | Answer to an already processed message: `ack`, `nack` or `conflict` (409) | ack |
| `STUB_REJECT_SERIALS` (`reject_serials`) | Household serials that get a NACK | none |
| `STUB_SIGNATURE` | The expected signature; empty means it is not checked | empty |
| `STUB_RECORD_PATH` | JSON-lines file that records every request (git-ignored `records/`) | none |
| `STUB_SEED` (`seed`) | Random seed, so error patterns repeat | none |

A message is a duplicate if its `Idempotency-Key` header, or the `internal_record_id` of one of its households, was already processed.
Every duplicate is listed at `/_stub/duplicates`. A correct sender keeps that list empty.

## Control API

| Call | Returns |
| --- | --- |
| `GET /_stub/stats` | Counts: requests, processed, households, members, errors before processing, hung, rejected, duplicates |
| `GET /_stub/received[?limit=n]` | Every request as recorded. The signature is replaced by `[checked]` |
| `GET /_stub/duplicates` | The duplicate log |
| `GET` and `POST /_stub/config` | The current settings, or changes to them |
| `POST /_stub/reset` | Forgets everything received and keeps the settings |
