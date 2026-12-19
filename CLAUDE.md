# CLAUDE.md: databridge-jobs

## Role

`databridge-jobs` is the CCT DataBridge jobs engine on Apache Airflow 3, with DAGs written in Python. It runs every pipeline step and every schedule: land, transform, load, reconcile, retries, retention and source pulls, and it resumes unfinished work after a failure.

It holds no business decisions. It reads configuration from the backend, does the work and reports results back.

## Boundaries

- DAGs: `cct_ingest` (land and transform, ends at Pending approval), `cct_load` (load and reconcile, started by the backend only after approval), `cct_retention`, `cct_retry`, `cct_source_pull`.
- Runs are started by `databridge-be` through the Airflow REST API with `conf = {batch_id}`. DAGs never decide whether a batch may proceed.
- Batch status, approvals and audit entries change only through the backend's internal API (`/internal/v1/...`, service token). Never write those tables directly.
- Reads and writes the `landing`, `staging`, `rejects` and `loaded` tables in bulk through SQLAlchemy Core, with a database role limited to those schemas. Never touches the `control` schema or the Django migrations; the backend owns the schema.
- Reads uploaded files from the file store; never writes them.
- Retries, timeouts, pools and schedules live in shared DAG defaults and Airflow configuration, connections and variables, never inline in a task.
- Each destination is a connector in `connectors/`; adding a destination means adding a connector, not changing the pipeline.
- Delivery rules: land, transform and reconcile are upserts keyed by batch and row; registry loads carry an idempotency key; a send whose outcome is unknown is marked Confirmation pending and never resent automatically.
- Keeps its own Airflow metadata database for run history and task state; checkpoints live in the DataBridge database (`batch_checkpoint`).
- The same Airflow will host other projects' DAGs; keep CCT code under `dags/cct/` and shared code generic.

## Planned layout

```
dags/cct/             cct_ingest, cct_load, cct_retention, cct_retry, cct_source_pull
dags/common/          shared DAG factories and defaults (retries, timeouts, alerts)
databridge_tasks/     land, transform, load, reconcile; checkpoints; validation rules
connectors/           nsipa_registry, later spar, pbms, openbq_hub
plugins/              custom operators and hooks
docker-compose.yaml   local Airflow (scheduler, workers, web UI, Redis, metadata DB)
```

## The three repositories

| Repository | Owns | Stack |
| --- | --- | --- |
| `databridge-fe` | The console screens, the same look and flow as the cct-databridge console | React + TypeScript, Vite |
| `databridge-be` | Users, roles, sources, destinations, mappings, batches, approvals, settings, audit, the API | Python 3.12, Django + DRF, Django ORM, PostgreSQL |
| `databridge-jobs` | Running work: land, transform, load, reconcile, retries, every schedule, resume after failure | Apache Airflow 3 (Python DAGs), its own metadata database |

The repos depend on each other only through documented APIs (see `docs/architecture.md`, "Contracts between repos"). The full design is in `docs/architecture.md`; read it before any change.

## The reference repository: cct-databridge

`registry/cct-databridge` is a READ-ONLY reference: never edit, checkout, commit, stash or run git write commands in it. Read it only with file reads or `git -C cct-databridge show feature/server-etl-pipeline:<path>`. At the end of every task, run `git -C cct-databridge status --porcelain` and confirm it is unchanged.

## Ground rules (same in all three repos)

- cct-databridge is reference only (see above). Reuse its ideas, wording and rules; never import or copy its Node code as-is.
- Approval before any load, maker-checker, write-once landing rows and the append-only audit log are not configurable.
- Duplicates are checked within one file only, never against earlier batches or loaded records. The duplicate key is configured per source mapping. A file whose checksum matches an earlier upload is stopped.
- Every number, size, interval, retry count, pool size and retention period comes from configuration, with a documented default. Nothing is hardcoded.
- Secrets live only in `.env` files that are git-ignored, with `.env.example` committed. Never print secrets in logs.
- Every task must be safe to run twice (idempotent), and every long step saves a checkpoint so a retry continues where it stopped.
- The UI says "NSIPA Registry", never "NSR". Roles are Read Only, Operator and Platform Admin. Tables show 8 rows per page, newest first.
- Every phase ends with tests passing, a short report of what changed, and the cct-databridge status check.
