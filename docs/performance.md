# Performance

How fast CCT DataBridge moves a file from upload to RECONCILED, where the time goes, what was tuned, and how to scale
out. Every number below comes from [tests/bench/benchmark.py](../tests/bench/benchmark.py); raw results are in
`tests/data/generated/bench/results.jsonl` (git-ignored).

## How it was measured

- **Files**: synthetic CSV like the provided file: unique NINs, complete households (about 4.1 people each, 243
  households per 1,000 rows), every row valid. `tests/tools/make_test_files.py` streams them, so a 1,000,000-row file
  (271 MB) is written without holding it in memory.
- **Destination**: the NSIPA Registry stub with 200 ms latency per message, 50 households per message.
- **Host**: one laptop, Docker Desktop on WSL2, 8 CPUs and 16 GB shared by everything: both PostgreSQL databases,
  Redis, the Airflow scheduler, API server, DAG processor, triggerer and one Celery worker, the backend, MinIO and the
  stub. The work competes with itself for CPU, so these are floor numbers for one machine.
- **Clock**: upload (the API answers 201), then the batch status polled every second. "Checks" is upload to
  PENDING_APPROVAL; "load" is approval to RECONCILED. Stage times are the Airflow task instances' start and end
  (wall), summed over mapped tasks for busy time.
- **Memory**: each task reports its own peak RSS (`ru_maxrss`, in its XCom as `peak_rss_mb`); containers are sampled
  with `docker stats` every second.

```sh
.venv/Scripts/python -m tests.bench.benchmark 1000 5000 100000 1000000 --latency-ms 200
```

## Results

Tuned settings (see "Tuning" below): `chunk_rows` 5000, `transform_parallelism` 8, `databridge_send_max_parts` 16,
pool `nsipa_registry` 8 slots, worker concurrency 16, backend `GUNICORN_WORKERS` 8.

| Rows | land s | check s (tasks) | finish s | Upload → pending approval s | verify s | pack s | send s (tasks) | reconcile s | Approval → RECONCILED s | End to end s | Rows/s | Loaded | Balanced | Duplicate keys at registry |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | ---: |
| 1,000 | 3.9 | 0.9 (1) | 1.6 | 10.8 | 0.5 | 2.0 | 2.8 (5) | 1.3 | 9.9 | 20.7 | 48 | 1,000 | yes | 0 |
| 5,000 | 2.8 | 5.3 (1) | 1.8 | 17.3 | 0.9 | 6.1 | 8.9 (16) | 1.1 | 22.4 | 39.7 | 126 | 5,000 | yes | 0 |
| 100,000 | 38.8 | 43.5 (8) | 36.5 | 123.2 | 7.8 | 44.2 | 61.5 (16) | 1.6 | 124.9 | 248.1 | 403 | 100,000 | yes | 0 |
| 1,000,000 | 271.8 | 267.0 (8) | 248.6 | 798.8 | 15.7 | 481.4 | 622.8 (16) | 1.4 | 1,142.4 | 1,941.2 | 515 | 1,000,000 | yes | 0 |

Every task in every run above succeeded on its first try. Throughput grows with the file (403 rows/s at 100,000,
515 at 1,000,000) because the fixed costs are spread over more rows; the stages themselves scale linearly.

An earlier 1,000,000-row run found a defect: the backend computed the batch hash row by row in Python inside the
TRANSFORMED request, which took longer than the 30 s client timeout, so finish failed three times (its fourth try
passed once the fix was deployed). The hash is now one SQL pass per chunk: 0.27 s for 100,000 rows instead of 6 to
10 s (see "Fixes" below). The table shows the clean rerun on the final code.

### Memory stays flat

Peak RSS of one task process, in MB:

| Task | 1,000 | 5,000 | 100,000 | 1,000,000 |
| --- | ---: | ---: | ---: | ---: |
| land | 216 | 216 | 236 | 232 |
| check (one part) | 206 | 275 | 337 | 334 |
| finish | 196 | 198 | 232 | 226 |
| pack | 194 | 217 | 295 | 300 |
| send (one part) | 193 | 194 | 194 | 186 |
| reconcile | 191 | 191 | 191 | 189 |

From 100,000 to 1,000,000 rows (ten times the data) no task grows by more than 5 MB. Memory follows the
configured page sizes, not the file: land and check hold one chunk (`chunk_rows`, so check is about 130 MB higher at
5,000 rows per chunk than at 1,000); finish holds one page of households; pack holds one page of
`databridge_pack_page_households`; send holds one message. About 190 MB of each is the Airflow task runtime itself.

The worker container peaked at 2.4 GB with up to 16 task slots busy (8 check parts or 8 send parts plus others).
PostgreSQL reached 4.6 GB at 1,000,000 rows, most of it page cache counted by `docker stats`.

### Before tuning

The same code with the shipped defaults (`chunk_rows` 1000, `transform_parallelism` 4, 64 send parts, pool 4,
gunicorn 3), before the pack and send fixes below:

| Rows | Upload → pending approval s | Approval → RECONCILED s | End to end s | Rows/s |
| ---: | ---: | ---: | ---: | ---: |
| 1,000 | 13.2 | 12.8 | 26.0 | 38 |
| 5,000 | 30.5 | 50.1 | 80.6 | 62 |
| 100,000 | 164.9 | 387.2 | 552.1 | 181 |

At 100,000 rows: checks 25% faster, load 3.1 times faster, end to end 2.2 times faster.

## Against cct-databridge

cct-databridge (`feature/server-etl-pipeline`) reconciles 1,000 rows in about 3 s and 5,000 in about 11.5 s, in one
Node process with no Airflow. DataBridge takes 20.7 s and 39.7 s. Where the difference goes, at 1,000 rows:

- **Inside tasks, about 15 s** (ingest 7.5, load 7.1, summing each task's wall time). Of this, about 0.5 s per
  task is fixed: a fresh task process, imports, and the backend checks each task makes before it works. `plan`,
  `parts` and `cleanup` do almost nothing and still take 0.5 to 1 s each, so about 6 s of the 15 is that fixed cost
  over 11 tasks. The rest is the work, mostly per-batch fixed steps (read the mapping, checkpoints, the batch hash,
  status changes) rather than rows.
- **Between tasks, about 5 to 8 s**: the scheduler seeing one task end and queueing the next, and starting each DAG
  run (after the upload and after the approval).
- **Upload, about 2 s**: the file to MinIO, the checksum, the ingest trigger.

So well over half of a small batch's time is orchestration. That is the price of what Airflow gives: each step
is a separate task that can crash and be retried from its checkpoint, mapped steps run in parallel on any worker, and
nothing is lost if a process dies (see [resilience-report.md](resilience-report.md)). cct-databridge holds a whole
file in one process, so it cannot resume after a crash or spread work across machines.

The fixed cost stops mattering as files grow. At 100,000 rows orchestration is about 15 s of 248 s. DataBridge then
runs at about 400 rows/s end to end on this laptop, with memory flat, against the registry's 200 ms per message.

### Where the time goes at 100,000 rows

- **land, 39 s**: streaming 27 MB from MinIO, parsing CSV and checking the SHA-256 while reading, `INSERT ... ON
  CONFLICT DO NOTHING` in chunks, one checkpoint per chunk. One task: a file is read in order.
- **check, 44 s wall (322 s busy over 8 parts)**: cleaning, mapping and validating every row with the rules, then
  upserting work rows. CPU bound and parallel; on 8 CPUs shared with PostgreSQL and the rest, 8 parts is the useful
  limit here.
- **finish, 36 s**: in-file duplicates in one SQL pass (window functions), whole households to staging or rejects,
  counts. One transaction, so a retry starts it again from scratch.
- **batch hash, 3 times**: at TRANSFORMED, at approval and in verify. Now well under a second each at 100,000 rows.
- **pack, 44 s**: building each household's message with the connector (the JavaScript-exact mapping, about 100
  field rules per person) and storing deliveries a page at a time. CPU bound, one task.
- **send, 61 s**: 486 messages, 8 at a time (the pool). Each costs about 1 s of task time: 200 ms at the registry,
  about 110 ms of backend calls (read the delivery, attempt-start, attempt-result), and the rest rebuilding the exact
  bytes from staging and writing `loaded.record`, on CPUs shared with PostgreSQL and the checks.

## Tuning (settings only)

| Setting | Where | Before | After | Effect |
| --- | --- | ---: | ---: | --- |
| `chunk_rows` | backend setting | 1000 | 5000 | fewer round trips and checkpoints in land and check; memory per check part up about 130 MB (flat in rows) |
| `transform_parallelism` | backend setting | 4 | 8 | one check part per CPU: check 48 s → 44 s at 100,000 (CPU shared), more on a bigger worker |
| `nsipa_registry` pool | `NSIPA_REGISTRY_POOL_SLOTS`, jobs and backend `.env` | 4 | 8 | twice the parallel sends; set it to what the registry accepts |
| `databridge_send_max_parts` | `AIRFLOW_VAR_DATABRIDGE_SEND_MAX_PARTS` | 64 | 16 | 64 tasks for 8 slots wasted about 3 s of start-up each; about twice the pool slots is enough. New default: 16 |
| `GUNICORN_WORKERS` | backend `.env` | 3 | 8 | 3 workers queued the senders' calls behind each other and the console's polling; keep at least the pool slots plus a few |
| `AIRFLOW_WORKER_CONCURRENCY` | jobs `.env` | 16 | 16 | already 2 per CPU; the limit was CPU, not slots |
| DB pool (`databridge_db` extra `pool_size`/`max_overflow`) | jobs `.env` | 2/2 | 2/2 | each task is one process using one connection at a time; a bigger pool per process buys nothing |

An `AIRFLOW_VAR_*` value in `.env` wins over a Variable set with the CLI or UI: change it in `.env` and run
`docker compose up -d`.

## Fixes found by the benchmark

- **land** failed on CSV (the checksum stream lacked methods `io.TextIOWrapper` needs). Fixed, with a test.
- **finish** found in-file duplicates in Python over every key. Now one SQL query with window functions; same rules.
- **pack** sent all deliveries in one request (6 MB at 100,000 rows, refused by the backend). Now it streams staged
  households a page at a time (`databridge_pack_page_households`), stores each page and saves a checkpoint, so memory
  is one page and a retry continues after the last stored page.
- **pack and send** spent most of their time in `json.dumps` called once per value. Plain values (strings,
  integers, booleans, null and floats JavaScript writes the same way) are now serialised in one call; anything else
  keeps the JavaScript-exact path. The golden test (byte-for-byte against the cct-databridge mapper) and a randomised
  equivalence test guard it. Pack: 177 s → 44 s at 100,000 rows.
- **send** read the batch twice per message. Now once per task.
- **batch hash** was computed row by row through the ORM inside a request: 6 to 10 s at 100,000 rows, timeouts at
  1,000,000. Now PostgreSQL hashes fixed chunks (`BATCH_HASH_CHUNK_ROWS`) and the backend hashes the chunk digests.
  The chunk size used is saved with the hash, so changing the setting never blocks a batch waiting for approval.

### Indexes

`pg_stat_user_tables` after a 100,000-row run (statistics reset first) showed sequential scans on:

- `staging.work_row`: one, reading the batch's 100,000 rows: the in-file duplicate query, which needs every row of
  the batch anyway. No index helps.
- `control.nsr_delivery` (11 scans, 20,842 rows read) and `control.job_run` (583 scans): `cct_send_retry` looks for
  DELIVERY_FAILED deliveries across every batch, and `cct_trigger_reconciler` reads runs by DAG and state, both every
  few minutes, on tables that grow with every batch. Added `nsr_delivery_status_idx (status)` and
  `job_run_dag_state_idx (dag_id, state)` (migrations `batches 0005`, `orchestration 0003`).
- `control.batch_checkpoint` and other control tables: a few rows, so PostgreSQL scans them whatever the index; the
  lookups already have unique indexes for when they grow.

The pack queries were checked with `EXPLAIN ANALYZE` on the 100,000-row batch: a page of 2,500 households is an
index scan on `household_pkey` (2.8 ms) and its members an index scan on `stg_member_household_idx` (0.1 ms). The
other staging, rejects and loaded tables showed no sequential scans in the statistics above.

## Scaling out

Everything above ran on one machine. The pipeline is built to spread out:

1. **More Airflow workers.** Workers are stateless: start more `airflow-worker` containers on other hosts, pointed at
   the same Redis and metadata database, with the code mounted at `/opt/airflow/databridge` and the same
   connections. Check parts, send parts and different batches then run on separate machines. `transform_parallelism`
   should then be the total CPUs for checks across workers, and `databridge_ingest_max_active_runs` and
   `databridge_load_max_active_runs` cap how many batches move at once.
2. **Separate queues for transform and send.** Checks are CPU bound; sends mostly wait on the registry. Give them
   their own Celery queues so a big file's checks never delay another batch's sends: set the Airflow Variables
   `databridge_transform_queue=transform` and `databridge_send_queue=send` (default `default`, which every worker
   reads), then run CPU-sized workers with `airflow celery worker -q transform --concurrency <CPUs>` and lighter ones with
   `airflow celery worker -q send --concurrency <pool slots>`. Land, finish, pack and reconcile can stay on the default
   queue.
3. **A pool per destination.** Each destination type has its own Airflow pool, named after its connector
   (`nsipa_registry` now; a new connector adds its own pool in `airflow-init`). The pool caps parallel sends to that
   destination whatever the number of workers, so adding workers never overloads a registry. Size it to what the
   registry accepts, set `databridge_send_max_parts` to about twice the slots, and give the backend enough gunicorn
   workers for the calls (about four per message).
4. **The databases.** At this scale PostgreSQL shares the host's CPUs with everything. On separate hosts, give the
   DataBridge database its own machine first; landing and staging writes are bulk inserts and need disk throughput
   more than CPU.
