# CCT DataBridge: three-repo architecture proposal

Dec 17, 2026 · @Shivam

## Summary

CCT DataBridge is rebuilt as three independent repositories: a frontend, a Django backend for the application logic, and an Apache Airflow jobs engine that runs every pipeline step. The existing `cct-databridge` repository stays unchanged; only its console UI is used as the visual reference.

| Repository | Owns | Stack |
| --- | --- | --- |
| `databridge-fe` | The console screens, the same look and flow as today | React + TypeScript, Vite |
| `databridge-be` | Users, roles, sources, destinations, mappings, batches, approvals, settings, audit, the API | Python, Django + Django REST Framework, Django ORM, PostgreSQL |
| `databridge-jobs` | Running work: land, transform, load, reconcile, retries, schedules, resume after failure | Apache Airflow (Python DAGs), its own metadata database |

The split follows the engineering review of 17 December 2026: the jobs engine is a standard framework rather than hand-built code, it is kept apart from DataBridge business logic, and it is shared with OpenBQ, the Social Registry, SPAR and PBMS.

## Why the design changes

The current branch works (5,000 rows reconciled in about 11 seconds in testing), but its job queue, leases, retries and scheduling are hand-written in Node. Each concern raised in the review maps to a specific part of the new design.

| Concern raised | How the new design answers it |
| --- | --- |
| Don’t reinvent the wheel | Airflow provides scheduling, retries, run history, task state and restart. DataBridge writes only the tasks. |
| Keep application logic apart from the jobs engine | The backend owns who may do what. Airflow owns running work and knows nothing about CCT rules. |
| One stack across projects | One shared Airflow serves CCT DataBridge, OpenBQ, the Social Registry, SPAR and PBMS. Each project adds its own DAGs. |
| Resume after a full outage | Airflow keeps every task’s state in its metadata database and reschedules unfinished tasks on restart. Each task also saves a per-chunk checkpoint, so a retry continues where it stopped. |
| Repeating a job must be safe | Each job type declares its delivery rule: registry loads are safe to repeat (idempotency keys); payments must run at most once. |
| Visibility of runs | Airflow’s web UI shows every run, task, attempt, duration and log. The DataBridge console shows the business view per batch. |
| Event and scheduled triggers | Events (file uploaded, batch approved, API push) start DAG runs through the Airflow REST API. Cron schedules run retention, retries and source pulls. |
| An ORM, not raw SQL | Django ORM models and migrations own the DataBridge schema. |
| Configurable destinations | A destination table plus one connector per destination type. Adding SPAR is a new connector, not a pipeline change. |
| Population scale | Chunked, parallel tasks; Airflow pools cap the load on each destination; workers scale out independently of the API. |

## System overview

*Diagram: The backend decides, Airflow runs the work (system overview · 3 repos, 2 data stores, sources and destinations)*

The frontend talks only to the backend. The backend owns every decision and starts Airflow runs; Airflow does the heavy work, writes rows in bulk and reports status back. Airflow also keeps its own metadata database for run history, which is not shown.

## The three repositories

Each repository builds, tests and deploys on its own, and talks to the others only through documented APIs.

### databridge-fe (frontend)

The console, rebuilt to look and behave like the current `cct-databridge` UI: same pages, wording (“NSIPA Registry”, “Sample Files”), roles and pagination.

- Calls only `databridge-be`; never Airflow or the database.
- Shows batch progress by polling the backend, so closing the tab affects nothing.
- Uploads files to the backend; no parsing, validation or sending in the browser.
- Pages: Overview, Add Records, Data Imports, Approvals, Transfers, Send History, Exceptions, Sources, Destinations, Mappings, Settings, Audit Log.

```
databridge-fe/
  src/pages/        one folder per console page
  src/components/   tables with pagination, status chips, stage timeline
  src/api/          typed client generated from the backend OpenAPI spec
  src/auth/         login, role-based menus
  Dockerfile        static build served by nginx
```

### databridge-be (backend, Django + DRF)

The system of record for DataBridge: every business rule and every decision lives here.

- Authentication and three roles: Read Only, Operator, Platform Admin.
- Sources, destinations, mappings, settings, all edited by admins and audited.
- Batches and their 13 statuses; approvals with maker-checker and batch-hash checks.
- Uploads: stores the file, records it, then asks Airflow to start the ingest DAG.
- Internal API for the jobs engine: report progress, change a batch status, read configuration.
- Owns the database schema through Django migrations.

```
databridge-be/
  config/           Django settings and URLs
  apps/accounts/    users, roles, permissions
  apps/sources/     sources, destinations, mappings
  apps/batches/     batches, status machine, approvals, rejects, corrections
  apps/records/     landing, staging, rejects, loaded models
  apps/audit/       append-only audit log
  apps/settings/    business settings editable in the console
  apps/orchestration/ Airflow REST client, internal job API
  openapi.yaml      the contract the frontend and jobs engine use
```

### databridge-jobs (jobs engine, Apache Airflow)

Runs every pipeline step and every scheduled job. It holds no business decisions: it reads configuration and reports results to the backend.

- DAGs for CCT DataBridge, plus room for other projects’ DAGs in the same Airflow.
- A shared task library: chunked reading, checkpoints, connectors per destination.
- Its own metadata database for run history and task state.

```
databridge-jobs/
  dags/cct/          cct_ingest, cct_load, cct_retention, cct_retry, cct_source_pull
  dags/common/       shared DAG factories and defaults (retries, timeouts, alerts)
  databridge_tasks/  land, transform, load, reconcile; checkpoints; validation rules
  connectors/        nsipa_registry, later spar, pbms, openbq_hub
  plugins/           custom operators and hooks
  docker-compose.yaml  local Airflow (scheduler, workers, web UI, Redis, metadata DB)
```

## End-to-end flow

*Diagram: Nothing reaches the registry until a second person approves (end-to-end flow · one batch, 4 lanes, 2 DAG runs)*

One file is one batch, processed by two DAG runs with the human approval between them: `cct_ingest` ends at Pending approval, and only the backend’s approval starts `cct_load`. Every status change is made by the backend and written to the audit log; the frontend polls the batch page for progress.

### Duplicate checks: within one file only

DataBridge checks for duplicates inside the uploaded file only. It never compares records with earlier batches, pending batches or records already loaded; the destination registry owns duplicates across files. This keeps DataBridge generic and light: no growing index to search, no cross-batch locks, and the same pipeline works for any destination.

- The duplicate key is configured per source mapping, not coded: for CCT, the NIN, or name + birth date + household when there is no NIN.
- Within a file, the first row is kept; every repeat goes to rejects with the reason and the row it repeats.
- A household with a rejected member is held whole, so a family never reaches the registry split.
- The same person sent in two different files reaches the registry twice; the registry’s own duplicate rules decide what happens.
- The repeat-file check stays: a file whose checksum matches an earlier upload is stopped. It compares one checksum, not records, so it adds no load.

## Failure and resume

After a full outage, work resumes without anyone stepping in: Airflow finds the unfinished tasks, and each task continues from its last saved checkpoint.

### A full outage, step by step

1. A 100,000-row batch is half way through Transform: chunks 1 to 25 of 50 are saved. Power fails and every container stops.
2. The containers restart. The Airflow scheduler reads its metadata database and finds the Transform task still marked running, with no worker heartbeat.
3. Airflow marks that task failed and, because it has retries left, queues it again.
4. A worker starts the task. It reads the batch checkpoint (`last_chunk_done = 25`) from the DataBridge database and continues at chunk 26.
5. Chunk writes are keyed by batch and row number, so a chunk that was half written before the crash is overwritten, never duplicated.
6. When Transform finishes, the backend moves the batch to Pending approval, exactly as without the outage.

### Two levels of protection

| Level | Kept in | Protects against |
| --- | --- | --- |
| Task state: queued, running, failed, retrying, succeeded | Airflow metadata database | Lost work after a crash; a task forgotten or run twice by two schedulers |
| Checkpoint: last chunk done per batch and step | DataBridge database (`batch_checkpoint`) | Restarting a long step from row 1 |

Retries per task: 3, with growing waits, set in the shared DAG defaults. After the last retry the batch is marked Stopped with the reason, and an operator can re-run the single failed task from the Airflow UI or from the console.

### Delivery rules by job type

| Job type | Rule | How it is kept |
| --- | --- | --- |
| Land, transform, reconcile | Safe to repeat | Writes are upserts keyed by batch and row |
| Load to the NSIPA Registry | Safe to repeat | Every message carries an idempotency key (batch ID + household content hash); the registry must ignore a key it has seen (to confirm with the NSR team) |
| A send whose outcome is unknown (timeout after sending) | Never resent automatically | Marked Confirmation pending; a person checks with the registry and decides |
| Future SPAR payments | At most once | Record the intent before paying, confirm with the receiver after a crash, never retry blindly |

## Data and configuration

There are two databases and one file store: the DataBridge PostgreSQL holds all business data, Airflow’s own database holds only run history and task state.

### Where data lives

| Store | Owner | Contents | Kept |
| --- | --- | --- | --- |
| DataBridge PostgreSQL, schema `control` | Backend (Django migrations) | Users, roles, sources, destinations, mappings, settings, batches, status history, checkpoints, deliveries, audit log | Permanent |
| DataBridge PostgreSQL, schema `landing` | Backend | Raw rows exactly as received, write-once | Retention setting |
| DataBridge PostgreSQL, schema `staging` | Backend | Complete valid households waiting for approval | Until reconciled + retention |
| DataBridge PostgreSQL, schema `rejects` | Backend | Held households with the reason for each row | Retention setting |
| DataBridge PostgreSQL, schema `loaded` | Backend | Delivery outcome per household (registry ID, acknowledgement, batch), for reconciliation and audit; no duplicate checks run against it | Permanent |
| Airflow metadata database | Jobs engine | DAG runs, task instances, attempts, logs index | Airflow cleanup policy |
| File store (MinIO or S3) | Backend writes, jobs engine reads | Uploaded files, encrypted, named by checksum | Retention setting |

The jobs engine reads and writes the `landing`, `staging`, `rejects` and `loaded` tables in bulk through SQLAlchemy Core, with a database role limited to those schemas. Batch status, approvals and audit entries change only through the backend’s internal API, so one service owns every business decision.

### Where settings live

| Kind of setting | Examples | Set in | Changed by |
| --- | --- | --- | --- |
| Infrastructure, backend | Database URL, file store, encryption key, Airflow URL and credentials | Backend environment (`.env`, Kubernetes secrets) | DevOps, on restart |
| Infrastructure, jobs engine | Executor, worker count, pools, retries, timeouts | Airflow configuration, connections and variables | DevOps |
| Business rules | Hold threshold (20%), repeat-file check, in-file duplicate key per source, retention days, approver sample size | `control.app_setting`, edited in Settings | Platform Admin, audited |
| Destinations | Registry endpoint, authentication, message size, rate limit, connector type | `control.destination`, edited in Destinations | Platform Admin, audited |
| Schedules | Retention nightly, retry every 5 minutes, source pulls per source | Cron strings in DAG definitions, overridable per source | Developers; per source by admins |

Not configurable, by design: approval before any load, maker-checker, write-once landing rows, the append-only audit log.

## Contracts, deployment and reuse

The repos depend on each other only through three APIs, so each can be rebuilt or scaled without touching the others.

### Contracts between repos

| From | To | Call | Purpose |
| --- | --- | --- | --- |
| Frontend | Backend | Public REST API (`/api/v1/...`), JWT session | Every screen: upload, batches, approvals, settings, reports |
| Backend | Airflow | Airflow REST API: create a DAG run with `conf = {batch_id}` and run ID `cct_ingest__<batch_id>` | Start ingest after upload; start load after approval. A repeated call with the same run ID is refused, so a double click never starts two runs |
| Jobs engine | Backend | Internal API (`/internal/v1/...`), service token | Change batch status, report stage counts, read destination and mapping config |
| Source systems | Backend | Push API (`POST /api/v1/records`), API key | Records collected into an API batch that still needs approval |

The backend publishes an OpenAPI specification; the frontend client and the jobs engine’s backend client are generated from it.

### Deployment

- Local development: one Docker Compose file per repo, plus a top-level compose that starts all three with PostgreSQL, MinIO and Redis.
- Kubernetes: the frontend and backend deploy into the CCT namespace. Airflow runs as a shared service outside the OpenG2P core cluster, installed with the official Airflow Helm chart, with its own metadata database.
- Scaling: backend replicas behind the load balancer; Airflow workers scaled separately; an Airflow pool per destination caps parallel sends (for example 4 for the NSIPA Registry).

### Reuse for other projects

The shared Airflow is the common jobs engine for the programme. Each project brings its own DAG folder and connectors; scheduling, retries, monitoring and resume are shared.

| Project | Example DAGs | Destination |
| --- | --- | --- |
| CCT DataBridge | Ingest, load, retention, retries, source pulls | NSIPA Registry |
| OpenBQ | Fetch MOSIP registrations by cursor, score biometric quality | OpenBQ hub |
| Social Registry | Bulk imports, scheduled refresh from OpenCRVS | Social Registry |
| SPAR / PBMS | Check payment status, reprocess failed payments | Payment systems |

## Delivery plan and open decisions

The build goes in five phases, each ending with something that runs end to end; `cct-databridge` stays untouched as the reference throughout.

1. **Foundations.** Create the three repos, CI, Docker Compose, the backend models and migrations, login and the three roles, and a local Airflow with one sample DAG that calls the backend’s internal API.
2. **Ingest.** Upload in the frontend, file store, the `cct_ingest` DAG (land and transform with checkpoints), rejects, and the batch page with live progress.
3. **Approval.** Approvals page, maker-checker, batch hash, return for correction, and the trigger of `cct_load` on approval.
4. **Load and reconcile.** The NSIPA Registry connector with idempotency keys, Airflow pool limits, retries, confirmation pending, loaded records, the reconcile report, and Send History.
5. **Operate.** Retention and retry schedules, settings and destinations screens, audit log, outage tests (kill every container mid-batch and confirm the batch completes), and the 1,000 and 5,000-record benchmarks against today’s numbers.

### Open decisions

| Decision | Options | Proposed |
| --- | --- | --- |
| Airflow executor | CeleryExecutor (Redis + workers) or KubernetesExecutor (one pod per task) | Celery locally; decide for production with DevOps |
| Who runs the shared Airflow | This project or the platform team | Platform team, since several projects use it |
| Frontend framework | React + TypeScript, or a port of the current plain JavaScript console | React + TypeScript |
| Where validation rules live | Python code in the jobs engine, or rules as configuration both repos read | Rules as configuration, so the upload preview and the pipeline never disagree |
| Registry idempotency | Whether the NSIPA Registry honours an idempotency key | Confirm with the NSR team before Phase 4 |
| Scale target | Largest batch and daily volume to plan for | Confirm with the programme; drives chunk size and worker count |

Decided on 17 December 2026: duplicates are checked within a file only (see Duplicate checks).
