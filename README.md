# databridge-jobs

The CCT DataBridge jobs engine: Apache Airflow 3.4 with Python DAGs. It runs every pipeline step and schedule and holds no business decisions: it reads configuration from `databridge-be` and reports results through the internal API. See [docs/architecture.md](docs/architecture.md) and [CLAUDE.md](CLAUDE.md).

## The three repositories together

CCT DataBridge is three repositories that talk only through documented APIs ([docs/architecture.md](docs/architecture.md), "Contracts between repos"):

| Repository | What it is | Stack |
| --- | --- | --- |
| [databridge-be](https://github.com/shivamg9/databridge-be) | Users, roles, sources, destinations, mappings, batches, approvals, settings, audit; the API (`/api/v1/` for the console, `/internal/v1/` for the jobs engine) | Python 3.12, Django 5.2, DRF, PostgreSQL, MinIO (S3) |
| [databridge-jobs](https://github.com/shivamg9/databridge-jobs) | Running work: land, transform, load, reconcile, retries, retention, every schedule, resume after failure | Apache Airflow 3.4 (Python DAGs), its own metadata database |
| [databridge-fe](https://github.com/shivamg9/databridge-fe) | The console | React 19, TypeScript, Vite |

Run them locally side by side (Docker Desktop or Docker Engine with Compose v2), in this order:

```sh
git clone https://github.com/shivamg9/databridge-be.git
git clone https://github.com/shivamg9/databridge-jobs.git
git clone https://github.com/shivamg9/databridge-fe.git

cd databridge-be   && cp .env.example .env && docker compose up -d --build && cd ..   # creates the `databridge` network
cd databridge-jobs && cp .env.example .env && docker compose up -d --build && cd ..   # shared tokens and passwords: as in databridge-be/.env
cd databridge-fe   && docker compose up -d --build && cd ..
```

Fill in every value marked REQUIRED in each `.env` first (`.env.example` documents each one and its default). The backend starts Airflow runs through the Airflow REST API; the jobs engine calls the backend's internal API with a service token; the console calls only `/api/v1`.

| Port (host) | Service | Repository | Setting |
| --- | --- | --- | --- |
| 3000 | Console (nginx; `/api` proxied to the backend) | databridge-fe | `FE_HOST_PORT` |
| 5173 | Console dev server (`npm run dev`) | databridge-fe | |
| 8000 | Backend API (`/api/v1/health/`) | databridge-be | `BACKEND_HOST_PORT` |
| 5433 | DataBridge PostgreSQL | databridge-be | `POSTGRES_HOST_PORT` |
| 9000 / 9001 | MinIO S3 API / console | databridge-be | `MINIO_HOST_PORT`, `MINIO_CONSOLE_HOST_PORT` |
| 8080 | Airflow UI and REST API | databridge-jobs | `AIRFLOW_HOST_PORT` |
| 8090 | NSIPA Registry stub (`--profile stub`, tests only) | databridge-jobs | `NSIPA_STUB_HOST_PORT` |
| 5555 | Celery Flower (`--profile flower`, optional) | databridge-jobs | |

## Run locally

```sh
cp .env.example .env    # fill in every REQUIRED value; tokens and passwords shared with databridge-be come from its .env
docker compose up -d --build    # start databridge-be first: it creates the shared `databridge` network
```

The compose file is the official Airflow 3.4.1 template (CeleryExecutor, Redis, its own metadata PostgreSQL) with these changes: the image `databridge-airflow:local` is built from [Dockerfile](Dockerfile) (the official image plus [requirements.txt](requirements.txt)); secrets come from `.env` without defaults; examples are off; the metadata services are renamed `airflow-postgres` and `airflow-redis` (so they never clash with the DataBridge database on the shared network); the task library and connectors are mounted; every Airflow service joins the `databridge` network, where the API server is also `databridge-airflow`; and `airflow-init` creates the Airflow user databridge-be uses to start runs (`AIRFLOW_BACKEND_API_USERNAME` / `_PASSWORD`, role User).

Airflow UI: http://localhost:8080 (user and password from `.env`).

## DAGs

| DAG | What |
| --- | --- |
| `hello_backend` | Reads the destination list, then asks for RECEIVED → LANDED on the connection-test batch and saves a checkpoint. Safe to run twice: the second run gets `changed: false`. |
| `cct_ingest` | One uploaded file, from RECEIVED to PENDING_APPROVAL (or STOPPED). Started only by databridge-be, with `conf={batch_id}` and run ID `cct_ingest__<batch_id>`. |
| `cct_load` | An approved batch, to its destination and reconciled. Started only by databridge-be after approval, run ID `cct_load__<batch_id>`. See below. |
| `cct_retry` | One delivery after a person's decision: "Send again manually" (`cct_retry__<delivery_id>__<n>`) or "Mark as received" (`cct_retry__<delivery_id>__received`), `conf={batch_id, delivery_id}`. Sends only that delivery, only if it is RESEND_REQUESTED, then reconciles. |
| `cct_trigger_reconciler` | Every 5 minutes (`databridge_trigger_reconciler_schedule`), asks the backend to start `cct_load` for approved batches whose trigger never reached Airflow. The backend uses the same run ID, so a batch is never loaded twice. |
| `cct_retention` | Daily at 02:00 (`databridge_retention_schedule`). Purges landing, staging and rejects rows, and the uploaded files, of ended batches (RECONCILED, REJECTED, STOPPED) past their retention settings (backend: `landing_retention_days`, `staging_retention_days`, `rejects_retention_days`, `file_retention_days`). Never touches `control` or `loaded`. See below. |
| `cct_send_retry` | Every 5 minutes (`databridge_send_retry_schedule`). Sends again the deliveries that failed before reaching the registry (DELIVERY_FAILED with connect errors, 408, 429, 502, 503, or never attempted), up to `databridge_send_retry_max_rounds` times each, then reconciles their batches. CONFIRMATION_PENDING is never picked. |

### cct_ingest

`land → plan → check[0..n-1] → finish → cleanup`, implemented in [databridge_tasks/ingest.py](databridge_tasks/ingest.py). Each task reads the batch first and does nothing unless the batch is where it expects, so clearing or repeating a run is harmless.

- **land**: streams the file from the file store and checks the headers against the mapping. CSV is read straight from the stream. XLSX is copied to a temp file in pieces, then read with openpyxl in read-only mode. Missing or repeated mapped columns stop the batch; extra columns are reported. Rows go to `landing.raw_row` in bulk, `chunk_rows` at a time. Landing rows are write-once, so a repeated chunk uses `ON CONFLICT DO NOTHING`. A checkpoint (`land`) is saved after every chunk, and a retry skips the chunks already stored. The SHA-256 is recomputed while reading and must match the upload.
- **plan**: chunk boundaries over the landed rows, dealt into `transform_parallelism` parts. That number is a backend setting read at run time, and each part becomes one mapped task (dynamic task mapping).
- **check** (one per part, in parallel): cleans, maps and validates each row with [databridge_tasks/rules/](databridge_tasks/rules/), then upserts `staging.work_row` (a re-run of a chunk overwrites it). One checkpoint, `transform-<part>`, per chunk.
- **finish** (one transaction, rebuilt from scratch on retry): duplicates within the file, then whole households: staged households and members go to `staging`, held ones to `rejects`, and the stage counts are reported. If more than `hold_threshold_pct` of households are held, or none is valid, the batch is stopped. Otherwise it moves to TRANSFORMED, then PENDING_APPROVAL.
- **cleanup**: removes the work rows once the batch has left LANDED, and marks the job run done.

### cct_load

`verify → pack → parts_<type> → send_<type>[0..n-1] → reconcile`, implemented in [databridge_tasks/load.py](databridge_tasks/load.py).

- **verify**: the batch is APPROVED (or LOADING on a re-run) and its batch hash still matches. Otherwise nothing is sent.
- **pack**: reads the staged households and builds each message with the batch's destination connector (`connector_type` of the batch's destination row picks `connectors/<type>`). Messages are grouped within the destination's `households_per_message` and `max_body_bytes`, and stored once through the backend as `control.nsr_delivery` rows. Each delivery's idempotency key is the batch ID plus a hash of its household content hashes; each household's key is the batch ID plus its content hash. Households that fail the connector's checks are not sent and are counted. The batch then moves to LOADING. A repeated pack gets the stored deliveries back.
- **send_<type>**: one task per connector type, in the Airflow pool named after it (`nsipa_registry`, `NSIPA_REGISTRY_POOL_SLOTS`, default 4), mapped over at most `databridge_send_max_parts` parts. Each part sends its deliveries in order over one keep-alive connection. For each delivery the task rebuilds the exact bytes from staging with the stored timestamp, refusing if anything changed, records `attempt-start` (SENDING), sends, then records the result:
  - **accepted**: the ack is saved per household and `loaded.record` gets one row per person (the delivery outcome only);
  - **refused**: the reason is saved per household;
  - **timeout or connection lost after the request was sent, 5xx, or an unreadable 2xx**: CONFIRMATION_PENDING. Never resent automatically: a person checks with the registry, then uses "Send again manually" or "Mark as received";
  - **connect errors, 408, 429, 502, 503** (the request never reached the registry): sent again with equal-jitter backoff, up to `max_retries` (destination config). After that the delivery is not sent (DELIVERY_FAILED);
  - **401, 403, 404, TLS**: a configuration fault, not sent.

  A task retry that finds a delivery still SENDING closes it as CONFIRMATION_PENDING and does not send it.
- **reconcile** (runs when every send has ended): closes what is still open (SENDING becomes CONFIRMATION_PENDING, never attempted becomes DELIVERY_FAILED) and writes `loaded.record` for accepted deliveries. It then saves the report as `stage_counts.reconcile`: received = loaded + rejected + refused + pending + not sent, with `balanced` and the reasons. The batch moves through ACKNOWLEDGED to RECONCILED when everything is loaded, and to PARTIALLY_LOADED with the reasons otherwise.

### Operations

- **cct_retention**: the backend lists the due batches per store (`GET /internal/v1/retention/due/`). The task deletes their rows `databridge_retention_delete_rows` at a time, each page in its own transaction, then reports each store (`POST /internal/v1/batches/<id>/purged/`, which writes a batch event and a RETENTION_PURGED audit entry). The backend deletes the files itself (`POST /internal/v1/retention/files/`), because only it writes the file store. A run cut short finishes on the next run; a store is reported once, when it is empty. At most `databridge_retention_batch_limit` batches per store per run.
- **cct_send_retry**: `queue → send_<type>[..] → reconcile`. The backend picks and queues the deliveries (`POST /internal/v1/deliveries/auto-retry/`: RESEND_REQUESTED, NSR_AUTO_RETRY audit entry, at most `databridge_send_retry_limit` per run), and the same send tasks as `cct_load` send them in the destination's pool.
- **Alerts** ([dags/common/alerts.py](dags/common/alerts.py)): every task of every DAG gets `on_failure_callback`, which runs once, when the last retry has failed. It writes one ERROR log line starting `DATABRIDGE ALERT`, with DAG, task, map index, run, try, batch ID and a short error with long numbers removed (no row data, no secrets). If the Airflow connection named by `databridge_alert_webhook_conn_id` exists, the same JSON is posted to its host URL, with its password as a Bearer token, within `databridge_alert_timeout_seconds`. A failing webhook is logged and never fails anything else.
- **cct_ingest on final failure**: a batch still RECEIVED or LANDED is stopped with the reason "The checks failed after every retry", so it never waits forever.

### Connectors (`connectors/`)

`connectors/<type>/` exposes a `Connector` class (build, size, pack, body, headers, sender, send). A new destination type is a new folder: `cct_load` finds it with `connectors.available()` and adds its `send_<type>` task in pool `<type>`. Create that pool in `airflow-init`.

`nsipa_registry` produces the same messages as the cct-databridge NSR integration, field by field: mapping.json and value translations, household grouping and checks, the `{header, signature, message}` envelope, single, records and array formats, size limits, and the classification of every answer. The signature is the password of Airflow connection `nsipa_registry`. The signature is the `signature` field of the JSON body, never a header. DataBridge adds an `Idempotency-Key` header (`send_idempotency_header`) and a message ID derived from the delivery key, so every attempt carries the same ID. `send_client_headers` chooses between the cct-databridge client's headers (Content-Type, Accept, User-Agent) and Content-Type only. [tests/golden/](tests/golden/) runs the old `household-mapper.js` with `node`, read-only from the cct-databridge folder, on 133 households and compares every field and the message bytes.

### NSIPA Registry stub

[tools/nsipa_stub/](tools/nsipa_stub/README.md) is a local stand-in with configurable latency, error rate, timeouts after processing, duplicate behaviour and NACKs. It records everything it receives. Run it with `docker compose --profile stub up -d nsipa-stub`.

### Rules (`databridge_tasks/rules/`)

Ported from cct-databridge (`prototype/engine.js`, `server/records.js`, `server/etl/transform.js` and the household mapper) as Python driven by the source mapping JSON. The code holds no field names.

| Rule | Code | Mapping keys |
| --- | --- | --- |
| Cleaning: NFC, invisible characters removed, trim, spaces collapsed | — | — |
| Required field | `REQUIRED_FIELD_MISSING` | `fields[].required` |
| Formula refused (`= + - @`, unless a signed number) | `FIELD_VALIDATION_FAILED` | `formula_prefixes` |
| Masked value (`***`) | `MASKED_VALUE` | `masked_value_pattern` |
| Types: boolean, integer, decimal, date | `FIELD_VALIDATION_FAILED` | `fields[].type`, `boolean_values`, `date_formats` |
| Code lists: code or label, any case, stored as the code; multi-value split | `FIELD_VALIDATION_FAILED` | `code_lists`, `code_list_match`, `fields[].code_list` / `code_lists_any`, `multi_value_separators` |
| Regex, range, length; warning range | `FIELD_VALIDATION_FAILED`; warning `OUT_OF_EXPECTED_RANGE` | `regex`, `range`, `max_length`, `warn_range` |
| Date not in the future, age limit | `FIELD_VALIDATION_FAILED` | `not_future`, `max_age_years` |
| Conditional requirements | `REQUIRED_FIELD_MISSING` | `conditional_rules` |
| Transforms (title case, phone to +234) | — | `fields[].transform`, `transforms` |
| Household serial format | `FIELD_VALIDATION_FAILED` | `household.key_pattern` |
| Duplicate in this file (the first row is kept) | `DUPLICATE_IN_FILE` | `duplicate_key.primary`, `.fallback`, `.on_repeat` (`hold_household` or `drop_row`) |
| One failed or repeated member holds the whole household | `HOUSEHOLD_HELD` | `household.hold_whole_household` |
| Exactly one head | `NO_HEAD`, `MULTIPLE_HEADS` | `household.head` |
| Consent on every member | `CONSENT_NOT_GIVEN`, `CONSENT_MISSING` | `household.consent_field` |
| Household-level fields agree | `HOUSEHOLD_FIELD_CONFLICT` | `household.same_value_object` |
| Member count, household name and head flag set from the complete household | — | `household.member_count_field`, `name_field`, `head_flag_field` |

## Test

```sh
python -m venv .venv && .venv/Scripts/pip install -r requirements-dev.txt
.venv/Scripts/python -m ruff check .                                  # lint
.venv/Scripts/python -m pytest                                        # unit tests: no Airflow needed
docker compose exec airflow-scheduler airflow dags list-import-errors  # DAG import check in the running stack
# CI runs tools/check_dags.py in the built image instead (see .github/workflows/ci.yml)

# Integration: cct_ingest end to end on the running stacks (be and jobs), through the backend's public API.
DATABRIDGE_INTEGRATION=1 .venv/Scripts/python -m pytest tests/integration -s
```

[tests/tools/make_test_files.py](tests/tools/make_test_files.py) writes synthetic files to `tests/data/generated/` (git-ignored):

- `valid_1000.xlsx`: 1,000 rows in 243 households;
- `valid_5000.xlsx`: 5,000 rows;
- `planted_errors.xlsx`: a bad NIN, a repeated row and a household with no head.

Crash tests and the benchmark run against the running stacks (both projects up, jobs with `--profile stub`) and
write their results under `tests/data/generated/`:

```sh
.venv/Scripts/python -m tests.chaos.run                 # the four crash tests, twice in a row (docs/resilience-report.md)
.venv/Scripts/python -m tests.chaos.run --rounds 1 3    # one test once
.venv/Scripts/python -m tests.bench.benchmark 1000 5000 100000 1000000 --latency-ms 200   # docs/performance.md
.venv/Scripts/python -m tests.bench.benchmark 100000 --chunk-rows 5000 --parallelism 8 --pool-slots 8   # tuning
```

`tests/data/upload_dataset_1000_records.xlsx` (synthetic test data, see its "Read me" sheet) is checked by the integration suite too (1,000 valid rows, 243 households, 0 held).

## NSIPA Registry TEST run

The first real send is prepared in [docs/nsipa-test-run.md](docs/nsipa-test-run.md) (steps, checks, when to stop). The tools it uses:

| Tool | What it does | Sends to the registry |
| --- | --- | --- |
| [tools/nsipa_preflight.py](tools/nsipa_preflight.py) | DNS, TCP, TLS (certificate, host name, expiry) and one `GET /` from the worker | no record (one GET of the base URL) |
| [tools/nsipa_dry_run.py](tools/nsipa_dry_run.py) | builds every message of a batch with the real pack and rebuild code, read-only, signature masked | nothing |
| [tests/golden/compare_dry_run.py](tests/golden/compare_dry_run.py) | rebuilds a dry run's bodies with cct-databridge's mapper and envelope builder and compares the bytes | nothing |

Test files: [tests/data/nsipa/](tests/data/nsipa/) holds the first 1 and the first 10 households of `upload_dataset_1000_records.xlsx` (synthetic test data).

## Configuration

Connections are Airflow connections, set from `AIRFLOW_CONN_*` in `.env`:

| Connection | What |
| --- | --- |
| `databridge_backend` | The internal API. Password: the backend's `INTERNAL_SERVICE_TOKEN`. |
| `databridge_db` | The DataBridge database as `jobs_rw` (landing, staging, rejects and loaded only). Extra: pool size, overflow, connect timeout. |
| `databridge_filestore` | The uploads bucket, through a read-only user. Extra: endpoint, bucket, timeouts, retries. |

Business numbers (`chunk_rows`, `transform_parallelism`, `hold_threshold_pct`, `max_upload_rows`) are backend settings read at run time. Tuning comes from Airflow Variables, settable as `AIRFLOW_VAR_<NAME>`:

| Variable | Default | Used by |
| --- | --- | --- |
| `databridge_dag_retries` | 3 | `dags/common/defaults.py` |
| `databridge_dag_retry_delay_seconds` | 30 | first retry wait; grows exponentially |
| `databridge_dag_max_retry_delay_seconds` | 600 | longest retry wait |
| `databridge_dag_execution_timeout_minutes` | 60 | per task |
| `databridge_backend_connect_timeout_seconds` | 5 | `databridge_tasks/backend_client.py` |
| `databridge_backend_read_timeout_seconds` | 30 | |
| `databridge_backend_retries` | 3 | retries on 5xx only, exponential backoff |
| `databridge_backend_backoff_seconds` | 1 | |
| `databridge_backend_max_backoff_seconds` | 30 | |
| `hello_backend_batch_id` | — | the connection-test batch (seeded by the backend) |
| `databridge_ingest_max_field_bytes` | 1048576 | largest CSV cell |
| `databridge_ingest_copy_chunk_bytes` | 1048576 | piece size when reading a stored file |
| `databridge_ingest_max_active_runs` | 8 | `cct_ingest` runs at the same time |
| `databridge_transform_max_active_tis` | 16 | check parts running at the same time in one run |
| `databridge_trigger_reconciler_schedule` | `*/5 * * * *` | how often `cct_trigger_reconciler` runs |
| `databridge_load_max_active_runs` | 8 | `cct_load` runs at the same time |
| `databridge_send_max_parts` | 16 | most mapped send tasks in one run (more deliveries are grouped into these); about twice the pool slots |
| `databridge_pack_page_households` | 2500 | households packed, stored and checkpointed together (memory: one page) |
| `databridge_retry_max_active_runs` | 4 | `cct_retry` runs at the same time |
| `databridge_retention_schedule` | `0 2 * * *` | `cct_retention` |
| `databridge_retention_batch_limit` | 100 | batches purged per store in one run |
| `databridge_retention_delete_rows` | 5000 | rows deleted per transaction |
| `databridge_send_retry_schedule` | `*/5 * * * *` | `cct_send_retry` |
| `databridge_send_retry_max_rounds` | 3 | automatic resends of one delivery |
| `databridge_send_retry_limit` | 200 | deliveries queued per run |
| `databridge_transform_queue` | `default` | Celery queue of the check parts |
| `databridge_send_queue` | `default` | Celery queue of the send parts (see docs/performance.md, "Scaling out") |
| `databridge_alert_webhook_conn_id` | `databridge_alert_webhook` | Airflow connection for the alert webhook (absent: log only) |
| `databridge_alert_timeout_seconds` | 5 | webhook timeout |

A `AIRFLOW_VAR_<NAME>` in `.env` wins over a Variable set in the UI or CLI; change it in `.env` and run `docker compose up -d`.

Crash recovery and throughput are Airflow configuration, set in `docker-compose.yaml` from `.env`:

| Setting | Default | What |
| --- | --- | --- |
| `AIRFLOW_TASK_HEARTBEAT_TIMEOUT_SECONDS` | 90 | a running task with no heartbeat this long (its worker died) is failed and retried |
| `AIRFLOW_TASK_QUEUED_TIMEOUT_SECONDS` | 180 | a task queued this long without starting (message lost with Redis) is queued again |
| `AIRFLOW_WORKER_CONCURRENCY` | 16 | task slots per Celery worker |
| `AIRFLOW_PARALLELISM` | 32 | task slots in the whole installation |

The destination row (databridge-be, `NSIPA_REGISTRY_*`) holds the send settings: endpoint, households and bytes per message, connect and read timeouts, keep-alive and idle close, rate limit, retries and backoff, and the Idempotency-Key header. The pool size is `NSIPA_REGISTRY_POOL_SLOTS` here (default 4). Connection `nsipa_registry` holds the signature.

## Layout

| Path | What |
| --- | --- |
| `dags/cct/` | CCT DAGs: `hello_backend`, `cct_ingest`, `cct_load`, `cct_retry`, `cct_trigger_reconciler`, `cct_send_retry`, `cct_retention` |
| `dags/common/` | Shared DAG defaults and the per-connector send tasks |
| `databridge_tasks/` | Task library: `backend_client.py` (internal API), `ingest.py` (cct_ingest steps), `load.py` (verify, pack, send, reconcile), `operations.py` (retention, send retry), `readers.py` (streaming CSV and XLSX), `stores.py` (database and file store), `rules/` (validation and household rules) |
| `tests/tools/`, `tests/integration/` | The test-file generator, and the end-to-end test against the compose stacks |
| `tests/chaos/`, `tests/bench/`, `tests/golden/` | Crash tests, the benchmark, and the comparisons with cct-databridge |
| `connectors/` | One connector per destination type: `nsipa_registry` |
| `tools/nsipa_stub/` | The local NSIPA Registry stub |
| `tools/` | `nsipa_preflight.py`, `nsipa_dry_run.py` (NSIPA Registry TEST run), `check_dags.py` (DAG import check, CI) |
| `docs/` | Architecture, performance, resilience report, NSIPA Registry TEST run |
| `plugins/`, `config/` | Airflow plugins and the generated `airflow.cfg` (git-ignored) |

## CI

[.github/workflows/ci.yml](.github/workflows/ci.yml) runs on every push to `main` and every pull request, with no secrets: lint (ruff), unit tests (integration, chaos and benchmark tests need the running stacks and are not run), the DAG import check ([tools/check_dags.py](tools/check_dags.py), in the built Airflow image), Docker image build.

## Known gaps

- Geography fields are not derived yet.
- The MinIO image is dev-only: it is built from the archived October 2025 release. Production needs a maintained S3-compatible store.
- Published mappings must be frozen and versioned.
- The Airflow user that databridge-be starts runs with could have a narrower role than User.
- The real NSIPA Registry test is pending (Monday): everything is prepared, nothing has been sent to the registry yet ([databridge-jobs/docs/nsipa-test-run.md](https://github.com/shivamg9/databridge-jobs/blob/main/docs/nsipa-test-run.md)).
