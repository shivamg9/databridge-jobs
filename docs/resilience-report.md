# Resilience report

Phase 5 crash tests: what was killed, when, how long recovery took, and the final counts. Each test is a script in
[tests/chaos/](../tests/chaos/), automated and repeatable; it uploads a fresh synthetic file, kills or restarts
services at a measured point, does nothing by hand afterwards except the normal approval, and checks the result.

```sh
.venv/Scripts/python -m tests.chaos.run            # the four tests, twice in a row; stops at the first failure
.venv/Scripts/python -m tests.chaos.report --since-line N   # the tables below, from tests/data/generated/chaos/results.jsonl
```

**Result: all four tests passed twice in a row** (round 1 and round 2 below, one uninterrupted run of about 45 minutes,
on the final code and settings).

Setup: one laptop (Docker Desktop, 8 CPUs, 16 GB) running everything; the tuned settings of
[performance.md](performance.md); NSIPA Registry stub with 200 ms latency (500 ms in test 2, to keep the send window
open). The stub is never killed: it stands for the external registry and records every message it processes, so
duplicates are counted where they would matter.

## What every test checks at the end

- **No row twice**: staging and rejects hold each landed row exactly once (`staged + rejected = landed = rows in the
  file`, no row number repeated, none in both).
- **Counts balance**: the reconcile report says received = loaded + rejected + refused + pending + not sent, with
  `balanced: true`, and `loaded.record` has no row twice.
- **No idempotency key twice at the registry**: the stub's duplicate list is empty.
- **Unknown outcomes wait for a person**: no delivery is left SENDING; every message the registry processed is
  ACCEPTED, REFUSED or CONFIRMATION_PENDING, never "not sent", and none was sent again.

## Results

Recovery is measured from the moment the killed services are started again (`docker compose up -d`, or the
restart) to the moment the interrupted work makes progress again: a new checkpoint, a new message at the registry,
or the batch moving on. The "progress" in "when" is what was done at the kill (checkpoints: chunks landed or
checked; messages: received by the registry), read after the work had stopped.

| Round | Test | Killed | When | Recovery s | Final counts |
| ---: | --- | --- | --- | ---: | --- |
| 1 | 1 | `airflow-worker` (SIGKILL), restarted 3 s later | checks of 100,000 rows running, 8 of 20 chunks checked, 72 s after upload | 149 | PENDING_APPROVAL; landed 100,000, staged 100,000, rejected 0, duplicates 0; 8 check parts retried, each continued from its checkpoint |
| 1 | 2 | everything | mid-land: 2 of 10 chunks landed, 13 s after upload | 177 (compose up 135) | |
| 1 | 2 | everything | mid-transform: 3 chunks checked | 223 (compose up 148) | |
| 1 | 2 | everything | mid-send: 18 of 243 messages at the registry | 169 (compose up 145) | PARTIALLY_LOADED; landed 50,000, staged 50,000, duplicates 0; loaded 49,400 of 50,000, balanced; 243 deliveries: 240 ACCEPTED, 3 CONFIRMATION_PENDING (in flight at the kill); 243 messages processed by the registry, 0 duplicate keys |
| 1 | 3 | `backend` (SIGKILL) | approval committed, trigger not sent (in the test-only pause) | 59 | RECONCILED; 1,000 of 1,000 loaded, balanced; one `cct_load` run, one LOAD_TRIGGERED (by `databridge-jobs`, the reconciler) |
| 1 | 4 | `airflow-scheduler` (restart) | mid-transform: 6 chunks checked | 15 | |
| 1 | 4 | `airflow-scheduler` (restart) | mid-send: 10 of 243 messages at the registry | 22 | RECONCILED; 50,000 of 50,000 loaded, balanced; 243 ACCEPTED, 0 duplicate keys; no task retried (highest try 1) |
| 2 | 1 | `airflow-worker` (SIGKILL), restarted 2 s later | 8 of 20 chunks checked, 67 s after upload | 160 | PENDING_APPROVAL; landed 100,000, staged 100,000, rejected 0, duplicates 0; 8 check parts retried, each continued from its checkpoint |
| 2 | 2 | everything | mid-land: 2 of 10 chunks landed, 9 s after upload | 198 (compose up 144) | |
| 2 | 2 | everything | mid-transform: 8 chunks checked | 206 (compose up 136) | |
| 2 | 2 | everything | mid-send: 17 of 243 messages at the registry | 161 (compose up 137) | PARTIALLY_LOADED; landed 50,000, staged 50,000, duplicates 0; loaded 48,800 of 50,000, balanced; 243 deliveries: 237 ACCEPTED, 6 CONFIRMATION_PENDING; 243 messages processed by the registry, 0 duplicate keys |
| 2 | 3 | `backend` (SIGKILL) | approval committed, trigger not sent | 108 | RECONCILED; 1,000 of 1,000 loaded, balanced; one `cct_load` run, one LOAD_TRIGGERED (by the reconciler) |
| 2 | 4 | `airflow-scheduler` (restart) | mid-transform: 8 chunks checked | 20 | |
| 2 | 4 | `airflow-scheduler` (restart) | mid-send: 11 of 243 messages at the registry | 25 | RECONCILED; 50,000 of 50,000 loaded, balanced; 243 ACCEPTED, 0 duplicate keys; no task retried |

## The tests

### 1. Airflow worker killed mid-transform (100,000 rows)

`docker compose kill airflow-worker` while the 8 check parts run, then `docker compose up -d airflow-worker`.

What happened: the running check tasks stopped heartbeating. After `AIRFLOW_TASK_HEARTBEAT_TIMEOUT_SECONDS` (90 s)
the scheduler failed those tries and, after the retry delay (30 s), queued second tries. Each part read its
`transform-<part>` checkpoint and skipped the chunks already checked: every retried part checked only the rest
(10,000 of its 15,000 rows, or 5,000 of 10,000). Work rows are upserts keyed by batch and row, so a chunk caught
between its write and its checkpoint is simply written again. Finish then built staging and rejects once.

Recovery, about 150 to 160 s, is the heartbeat timeout plus the retry delay plus task start. Lower the timeout for
faster recovery, at the risk of failing a task whose worker is only slow.

### 2. Everything killed, three times in one batch (50,000 rows)

`docker compose kill` of every service of both projects (both PostgreSQL databases, Redis, the Airflow API server,
scheduler, DAG processor, triggerer and worker, the backend and MinIO), then `docker compose up -d` in both projects
and nothing else. Airflow is killed first and the DataBridge database a second or two later: in between the test
reads what was done.

- **Mid-land**: `land` had two chunks stored and checkpointed. After the restart the scheduler found the task
  instance running with no heartbeat, failed it, and its second try skipped the stored chunks. Landing rows are
  write-once (`ON CONFLICT DO NOTHING`), so a chunk written but not checkpointed is harmless; the file's SHA-256 is
  recomputed over the whole stream on every try.
- **Mid-transform**: as test 1, for every part at once, with the metadata database and Redis restarted too.
- **Mid-send**: 17 or 18 messages had reached the registry. Every send task stopped at once; the deliveries it was
  sending at that instant were SENDING (attempt-start is recorded before a request leaves). The second tries of the
  send tasks found them SENDING and closed them as CONFIRMATION_PENDING without sending: the registry may have
  received them, and only a person may decide (Send History: "Send again manually" or "Mark as received"). The rest
  were sent once. Reconcile then balanced the batch: PARTIALLY_LOADED, with the confirmation-pending households
  counted as pending.

Every message the registry processed is accounted for: 243 processed, 243 deliveries, no key twice. The 3 and 6
CONFIRMATION_PENDING deliveries had in fact reached the registry; DataBridge could not know that, so it did not
resend them, which is the rule.

Recovery is mostly Airflow starting: `docker compose up -d` returns when every container is healthy, 135 to 148 s on
this laptop (the API server and scheduler take longest). The interrupted task then waits for the heartbeat timeout
and retry delay (another 25 to 75 s, shorter when the restart already took longer than the timeout).

### 3. Backend killed between approval and DAG trigger (1,000 rows)

The gap is made wide on purpose: the backend is started with `AIRFLOW_TRIGGER_DELAY_SECONDS=90` (test only;
default and production value 0), which pauses after the approval is committed and before `cct_load` is requested.
The test approves, waits until the batch is APPROVED in the database, kills the backend (the approver's request gets
a dropped connection), checks that Airflow has no `cct_load` run, and starts the backend normally. For the test,
`cct_trigger_reconciler` runs every minute (Variable `databridge_trigger_reconciler_schedule`, put back afterwards).

What happened: the next reconciler run after `AIRFLOW_LOAD_TRIGGER_GRACE_SECONDS` (60 s) found the approved batch
with no started run and asked Airflow for `cct_load__<batch_id>` once. The batch loaded and reconciled. One run, one
LOAD_TRIGGERED audit entry, by `databridge-jobs`. Recovery, 59 and 108 s, is the grace period plus the wait for the
next minute's run. With the default schedule (every 5 minutes) it is up to about 6 minutes. The deterministic run ID
means a reconciler racing a late trigger still gets one run (Airflow answers 409 to the second).

### 4. Airflow scheduler restarted (50,000 rows)

`docker compose restart airflow-scheduler` while the checks run, and again while messages are sent.

What happened: running tasks are processes on the worker, not the scheduler, and kept running; the new scheduler
adopted them and queued the next tasks when they ended. No task was retried (every try number is 1), and the batch
reconciled with every message sent once. "Recovery" is the scheduler's restart until it reports healthy, 15 to 25 s;
work never stopped.

## Found while building the tests

- **A trigger that fails leaves no trace in the log.** In a trial round, an approval's trigger failed (Airflow
  answered 4xx, most likely because the `cct_load` DAG file was being edited and briefly did not import). The reconciler started the
  load 4 minutes later, as designed, but the reason was only in `job_run.last_error`, which the later success
  cleared. The backend now logs a warning and keeps the error in the LOAD_TRIGGER_FAILED audit entry.
- **The batch hash timed out at 1,000,000 rows** (found by the benchmark): see [performance.md](performance.md).
- **Recovery configuration.** Airflow's defaults (heartbeat timeout 300 s, queued timeout 600 s) made every recovery
  take 5 to 10 minutes. Both are now settings in `docker-compose.yaml` from `.env`, with defaults of 90 s and 180 s.
- **cct_ingest's final failure** left the batch RECEIVED forever. The DAG's failure callback now stops it with the
  reason, and every task's final failure raises an alert (log line, optional webhook).

## Settings that govern recovery

| Setting | Default | Effect on recovery |
| --- | --- | --- |
| `AIRFLOW_TASK_HEARTBEAT_TIMEOUT_SECONDS` | 90 | how long a dead worker's task waits before it is failed and retried |
| `AIRFLOW_TASK_QUEUED_TIMEOUT_SECONDS` | 180 | how long a task whose Celery message was lost (Redis killed) waits before it is queued again |
| `databridge_dag_retries` | 3 | tries after the first; a crash uses one |
| `databridge_dag_retry_delay_seconds` | 30 | wait before the first retry (grows exponentially up to `databridge_dag_max_retry_delay_seconds`) |
| `databridge_trigger_reconciler_schedule` | every 5 min | how soon a lost load trigger is retried |
| `AIRFLOW_LOAD_TRIGGER_GRACE_SECONDS` (backend) | 60 | a trigger younger than this may still be in flight and is left alone |
| `chunk_rows`, `databridge_pack_page_households` | 5000, 2500 | work redone after a crash: at most one chunk or page per task |
