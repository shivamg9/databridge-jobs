# NSIPA Registry TEST run

The first real send from DataBridge: the 1,000-record test file, to the NSIPA Registry TEST environment.

**Status: run on 2026-12-21. Every message was ACCEPTED on its first try:** 3 batches, 7 messages, 254 households,
1,046 people, 0 refused, 0 pending, 0 resends. The 1,000-record batch was approved by mistake before step 2 (see
section 6). The results are in section 6.

| | |
| --- | --- |
| Environment | `https://staff-nsr.openg2p.dpiforall.com`: the NSIPA Registry TEST environment (every OpenG2P module is deployed there for testing; live comes later). It accepts synthetic records. |
| Request | `POST https://staff-nsr.openg2p.dpiforall.com/partner/ingest_data?data_model=CCT_DATABRIDGE_INTAKE&register_id=a0000000-0000-4000-8000-000000000002&intake_form_id=c1000000-0000-4000-8000-000000000002` |
| Headers | `Content-Type: application/json` only |
| Signature | the `signature` field of the JSON body (`$.signature`), never a header. From the Airflow connection `nsipa_registry` (password). |
| Data | `tests/data/upload_dataset_1000_records.xlsx`: synthetic test data ("Read me" sheet), 1,000 member rows in 243 households |
| Pool | 2 parallel sends (`nsipa_registry` Airflow pool) |

## 1. Configuration (done)

Only the git-ignored `.env` files hold these values. Names only here.

| Repo | Variable | Value |
| --- | --- | --- |
| databridge-be | `NSIPA_REGISTRY_ENDPOINT` | `https://staff-nsr.openg2p.dpiforall.com` |
| databridge-be | `NSIPA_REGISTRY_ALLOW_SYNTHETIC` | `true` |
| databridge-be | `NSIPA_REGISTRY_INSECURE_TEST_ENDPOINT` | `false` |
| databridge-be | `NSIPA_REGISTRY_POOL_SLOTS` | `2` |
| databridge-be | `NSIPA_REGISTRY_SEND_IDEMPOTENCY_HEADER` | `false`: the first test matches the request cct-databridge sent. The idempotency key is still stored on every delivery and still gives every attempt of a delivery the same `message_id`. |
| databridge-be | `NSIPA_REGISTRY_SEND_CLIENT_HEADERS` | `false`: Content-Type only (see "Headers" below) |
| databridge-be | `NSIPA_REGISTRY_PATH`, `_DATA_MODEL`, `_REGISTER_ID`, `_INTAKE_FORM_ID`, `_PARTNER_ID` | the specification's values, unchanged |
| databridge-jobs | `AIRFLOW_CONN_NSIPA_REGISTRY` | password = the signature, taken from `NSR_WEBHOOK_SIGNATURE` in cct-databridge's `.env` (17 characters) |
| databridge-jobs | `NSIPA_REGISTRY_POOL_SLOTS` | `2`; the Airflow pool `nsipa_registry` is set to 2 |

The seed was re-run: the destination row "NSIPA Registry" holds the TEST endpoint, `allow_synthetic: true`,
`send_idempotency_header: false`, `send_client_headers: false`, `pool_slots: 2`, and is enabled.

### Headers

The cct-databridge integration document says the request carries `Content-Type: application/json` and no other
header. Its client code (`server/integrations/nsr/client.js`) also sends `Accept: application/json` and
`User-Agent: CCT-DataBridge-NSR-Webhook`. The first test follows the document: `send_client_headers: false` sends
Content-Type only, and removes the headers the HTTP libraries would add on their own (`User-Agent`, `Accept`,
`Accept-Encoding`). Set `NSIPA_REGISTRY_SEND_CLIENT_HEADERS=true` and re-run the seed to send what the
cct-databridge client sends instead. Host, Content-Length and Connection are part of HTTP itself and are always sent,
as by Node.

### Safety until Monday

Pointing the destination at TEST means any load would now send there. Until the run:

- `cct_load`, `cct_retry`, `cct_send_retry` and `cct_trigger_reconciler` are **paused**. These are the only DAGs that
  send. `cct_ingest` (no sending) and `cct_retention` still run.
- The stack still holds batches from the Phase 4 and 5 stub tests, all for the same "NSIPA Registry" destination. They
  must not reach the registry: see step 0.

## 2. Dry run (done)

The 1,000-record file was uploaded and ingested (batch `e02d668c-918b-4ef1-ba1b-ad2115091bf8`, Pending approval):
1,000 rows, 243 households, 1,000 valid members, 0 held, 0 failed, 19.6 s. This batch is the one approved on
Monday: the same file cannot be uploaded twice (checksum).

`tools/nsipa_dry_run.py` then built every message: the real pack step against a read-only view of the backend
(nothing stored, no checkpoint, no status change; checked afterwards: still Pending approval, 0 deliveries), each
message's exact bytes from `load.rebuild`, the function the send step uses, and no HTTP client.

| Message | Format | Households | Members | Bytes |
| --- | --- | --- | --- | --- |
| 1 | records | 50 | 216 | 307,299 |
| 2 | records | 50 | 200 | 291,347 |
| 3 | records | 50 | 191 | 282,110 |
| 4 | records | 50 | 207 | 294,632 |
| 5 | records | 43 | 186 | 258,733 |
| **Total** | | **243** | **1,000** | **1,434,121** |

0 households blocked. Requests sent: 0.

**Golden comparison:** `tests/golden/compare_dry_run.py` rebuilt all 5 bodies with cct-databridge's own household
mapper and envelope builder (`household-mapper.js`, `payload-builder.js`, run read-only with Node) from the same
staged records, message ID, timestamp and partner ID, with the signature masked on both sides: **5 of 5 bodies are
byte-identical**. The golden mapper test (`tests/golden/test_golden_mapper.py`) also passes.

### The request, field by field, against cct-databridge

| Part | cct-databridge (document and code) | DataBridge dry run | Same |
| --- | --- | --- | --- |
| Method | POST | POST | yes |
| Scheme and host | `https://staff-nsr.openg2p.dpiforall.com` | the same | yes |
| Path | `/partner/ingest_data` | the same | yes |
| Query | `data_model=CCT_DATABRIDGE_INTAKE&register_id=a0000000-…-0002&intake_form_id=c1000000-…-0002` | the same, same order | yes |
| Headers | document: Content-Type only; code: also Accept and User-Agent | Content-Type only | as the document |
| Body keys | `header`, `signature`, `message`, in that order | the same | yes |
| `header.message_id` | `CCTDB-<ms>-<12 hex>`, hex random | `CCTDB-<ms>-<12 hex>`, hex from the delivery's idempotency key, so a retry repeats it | same shape |
| `header.sender_id` | `CCT_DATABRIDGE` | `CCT_DATABRIDGE` | yes |
| `header.timestamp` | ISO-8601 UTC, seconds, `Z` | the same | yes |
| `signature` | `NSR_WEBHOOK_SIGNATURE` | the same value (from cct-databridge's `.env`) | yes |
| `message`, 1 household | the household object (`single`) | the same | yes |
| `message`, 2+ households | `{"records": [...]}` (`records`, the batch default) | the same, 50 households per message | yes |
| Household objects | `household-mapper.js` | byte-identical (all 243) | yes |
| JSON encoding | `JSON.stringify` | the same bytes (`jsvalues.compact`) | yes |

The full first message, as the 1-household smoke test will send it, is in the appendix (signature masked; the
message ID and timestamp will differ on Monday).

## 3. Files for Monday

| File | Households | Rows | |
| --- | --- | --- | --- |
| `tests/data/nsipa/nsipa_test_1_household.xlsx` | 1 (HH-753461) | 4 | fresh synthetic household |
| `tests/data/nsipa/nsipa_test_10_households.xlsx` | 10 | 42 | fresh synthetic households |
| batch `e02d668c-…` (already ingested) | 243 | 1,000 | `upload_dataset_1000_records.xlsx` |

**No household is sent twice.** The two small files hold new synthetic households that are in neither the
1,000-record file nor any earlier test file. `tests/tools/make_nsipa_test_files.py` makes them, following the
generator's rules: labels not codes, `HH-######` serials (`HH-7#####` here), and a unique NIN, phone, account and BVN
for each person. It uses households of the 1,000-record file as templates and replaces every identifier, name,
contact, address and GPS point. Birth dates shift but ages stay the same. The seed is fixed (20261221).
`--check FILES` refuses any identifier found in the files given. It was checked against the 1,000-record file and the
31 generated test files: no clash, and the two new files share nothing. A search of every landed row in the stack
(3,077,145 rows, 57 batches) found none of the 114 new values. A known value was found 3 times, as a control.

Both files have been dry-run offline with `tools/nsipa_dry_run_file.py` (the pipeline's checks, transform and
pack, with no upload and no HTTP). Each is 1 message with 0 held, 0 failed and 0 blocked. Each body is
byte-identical to cct-databridge's golden builder (1 of 1 each).

## 4. Monday's run

Commands run from `databridge-jobs` (Git Bash: `export MSYS_NO_PATHCONV=1` first). `scheduler` below is
`docker compose exec -T airflow-scheduler`. Two people are needed: an Operator uploads, a different person approves
(maker-checker).

### Step 0: before anything

1. Stack healthy: `docker compose ps` in databridge-jobs and databridge-be.
2. The leftover stub-test batches must not reach the registry. They were cleaned up on 2026-12-21. Each action is
   in the audit log and cannot be undone:
   - 22 Pending approval: rejected as admin in Approvals ("Return for correction", Wrong file, reason "stub test
     data, not for the registry").
   - 2 APPROVED, never loaded: in databridge-be, run
     `docker compose exec -T backend python manage.py stop_batch <id> --by admin@databridge.local --reason "..."`.
     It accepts APPROVED batches with no deliveries only, and the `--by` user must be a Platform Admin.
   - 14 Confirmation pending deliveries: in databridge-be, run
     `docker compose exec -T backend python manage.py close_delivery_not_sent <ids...> --by admin@databridge.local --note "..."`.
     Each becomes DELIVERY_FAILED with reconciliation outcome `CLOSED_NOT_SENT`, and its households are marked NOT_SENT.
     Use it only when the message is known never to have reached the registry. A closed delivery is never retried.
3. DAGs: `cct_load` paused, `cct_retry`, `cct_send_retry`, `cct_trigger_reconciler` paused.
4. Pool: `scheduler airflow pools get nsipa_registry` shows 2.

**The stop switch:** `scheduler airflow pools set nsipa_registry 0 "NSIPA Registry parallel sends"` then
`scheduler airflow dags pause cct_load`. No new message leaves; a message already being sent finishes (its outcome is
recorded). Use it the moment anything below says stop.

### Step 1: preflight (sends no record)

    docker compose exec -T airflow-worker python - https://staff-nsr.openg2p.dpiforall.com < tools/nsipa_preflight.py

DNS, TCP, TLS (certificate, host name, days to expiry) and one `GET /` from the worker. All four must pass. **Stop**
on any FAIL. Any HTTP status for `GET /` is a pass (it proves a server answers); the ingestion path is never called.

Then unpause `cct_load` only: `scheduler airflow dags unpause cct_load`.

### Step 2: 1 household

1. Operator uploads `tests/data/nsipa/nsipa_test_1_household.xlsx` (source NASSCO). Wait for Pending approval:
   1 household, 4 valid members, 0 held.
2. The second person approves. The backend starts `cct_load`: 1 message, format `single`.
3. Check:
   - **HTTP status**: Send History, the delivery's attempts (`attempts[].http_status`), expected 200.
   - **Ack**: the delivery's `ack`: `ack_status` ACK, `status` succ, a `correlation_id`. Delivery ACCEPTED.
   - **Response body**: the redacted excerpt stored with each attempt (`attempts[].response_excerpt`). On the batch
     page it is under the "Details" button of a message. See "Response excerpt" below.
   - **Send History**: one row, ACCEPTED. Screenshot.
   - **Reconcile report** (batch page): received 1, loaded 1 household / 4 members, refused 0, pending 0; batch
     RECONCILED. Screenshot.
   - Ideally the registry team confirms HH-753461 arrived in the Household intake form.
4. **Stop** if the delivery is not ACCEPTED.

### Step 3: 10 households

Upload `tests/data/nsipa/nsipa_test_10_households.xlsx`, approve, and check the same things: 1 message (`records`,
10 households, 42 members), HTTP 200, ACK, received 10, loaded 10 / 42, refused 0, pending 0. **Stop** if anything is
not ACCEPTED.

### Step 4: 1,000 records (243 households)

Approve batch `e02d668c-918b-4ef1-ba1b-ad2115091bf8`. 5 messages (50, 50, 50, 50, 43 households), 2 at a time.
Watch Send History as they finish.

- **Stop at the first refusal** (REJECTED, or an ack with NACK/ERR), the first CONFIRMATION_PENDING, or a second
  retry in a row (HTTP 408/429/502/503 or timeouts). Then group the refused households' reasons (the reconcile
  report lists them with counts) and bring them to the owner before anything else.
- Increase the pool only if every message so far was ACCEPTED with normal response times, and only between
  batches. This batch has 5 messages, so 2 is enough for it.
- Expected end: RECONCILED, received 243, loaded 243 households / 1,000 members, refused 0, pending 0.

### Confirmation pending

A delivery whose outcome is unknown (a timeout after sending, a 5xx, a cut-off answer) becomes
CONFIRMATION_PENDING. **It is never sent again without the owner's say-so.** Not by DataBridge (no automatic
resend of a pending delivery), and not by anyone running this test: ask the registry team whether the households
arrived, then "Mark as received" if they did, or ask the owner before "Send again".

### Response excerpt

Each send attempt stores a redacted excerpt of the registry's answer (`connectors/nsipa_registry/excerpt.py`):

- **Size:** at most `response_excerpt_bytes` of UTF-8 (`NSIPA_REGISTRY_RESPONSE_EXCERPT_BYTES`, default 2048), cut
  on a character boundary and marked `…[cut]`.
- **JSON answers:** keep the values of the acknowledgement keys only. Every other value becomes `[redacted]`; the
  keys stay, so the shape is visible.
- **Other answers** (an HTML error page, for example) are kept as text with whitespace collapsed.
- **In everything kept:**
  - the signature is removed;
  - runs of 6 or more digits and email addresses are masked, except in `correlation_id` and `timestamp`, which are
    the registry's own references.

The backend also caps what it stores (`RESPONSE_EXCERPT_MAX_CHARS`, default 4096).

### Approving

"Approve batch" opens a confirmation that names the file and gives the records and households to send, plus any
held households. Only "Approve and send" approves, and the send starts at once. This was added after the
1,000-record batch was approved by mistake in place of the 1-household file (section 6).

### Afterwards

Record in this document, in a "Results" section: for each step, the batch ID, timings (approval to RECONCILED,
each message's duration), HTTP statuses, acks, the reconcile report (received, loaded, refused, pending), any
registry-side refusals with their messages, and the Send History screenshots (`docs/img/nsipa-test-run/`).
Then pause `cct_load` again until the next planned send.

## 5. Open points for the owner

All three points from before the run were settled on 2026-12-21:

1. The stub-test batches were cleaned up (step 0).
2. A redacted excerpt of each answer is stored with each attempt ("Response excerpt").
3. Fresh households were used in the small files, so no household was sent twice (section 3).

Still open:

- **An ACK confirms receipt, not that records were created.** Every acknowledgement had `ack_status: ACK` with
  `status` and `response_message_id` empty. DataBridge counts an ACK as "loaded". Ask the registry team to confirm
  that the 254 households (section 6) are in the Household intake form, and whether the registry reports
  processing results later (a callback or a status query).

## 6. Results (2026-12-21)

Registry answers are shown redacted, as DataBridge stores them. Times are UTC.

### Step 0: cleanup and checks

| Before | After |
| --- | --- |
| 23 Pending approval (22 stub tests + `e02d668c`) | 22 REJECTED, 1 Pending approval (`e02d668c`) |
| 2 APPROVED, never loaded | STOPPED (audit `BATCH_STOPPED`) |
| 14 CONFIRMATION_PENDING deliveries (3 stub batches) | DELIVERY_FAILED, `CLOSED_NOT_SENT`, with an audit note each |

There were 0 automatic-retry candidates afterwards. Backend, console and Airflow were healthy with no DAG import
errors. `cct_load`, `cct_retry`, `cct_send_retry` and `cct_trigger_reconciler` were paused, and the pool
`nsipa_registry` was 2.

### Step 1: preflight

| Check | Result |
| --- | --- |
| DNS | `staff-nsr.openg2p.dpiforall.com` → 13.233.236.183 |
| TCP 443 | connected, 81 ms |
| TLS | TLSv1.3, certificate `*.openg2p.dpiforall.com`, Let's Encrypt YE1, host name matches, expires 2027-01-21 (30 days) |
| `GET /` | HTTP 307, 122 ms, `nginx/1.24.0` |

All passed, and then `cct_load` alone was unpaused.

### Out of order: the 1,000-record batch was approved first

Batch `e02d668c-918b-4ef1-ba1b-ad2115091bf8` was approved by mistake at 06:36:24, through the console as
admin@databridge.local, before the 1-household file had been uploaded (06:41:14). At that moment it was the only
batch in Approvals. `cct_load` was already unpaused, so it was sent at once. The run was accepted as the step 4
result.

All 5 messages were ACCEPTED on their first try, with no resends. Maker-checker held throughout: the uploader was
operator@databridge.local and the approver was admin@databridge.local. To stop it happening again, approving now
asks for a confirmation that names the file and its counts (section 4, "Approving").

### Step 2: 1 household (batch `48d9a91b-f7a7-4094-9419-f17252604fa3`)

| | |
| --- | --- |
| File | `nsipa_test_1_household.xlsx`: 4 rows, 1 household (HH-753461), 4 valid, 0 held |
| Message | 1, format `single`, 6,346 bytes, `CCTDB-1797835309929-e2048c004b28` |
| HTTP | 200, 628 ms, try 1 |
| Ack | `ack_status` ACK, `correlation_id` `530cb3eefb2b4301af84474b78f86f06`, error code and message empty |
| Delivery | ACCEPTED |
| Reconcile | received 4, loaded 4, refused 0, pending 0, not sent 0, balanced. Batch RECONCILED |
| Timings | uploaded 06:41:14, approved 06:41:46, loading 06:41:50, RECONCILED 06:41:55 (9 s after approval) |

Response excerpt:

    {"message":{"ack_status":"ACK","timestamp":"2026-12-21T06:41:51.[redacted]","error":{"code":"","message":""},"correlation_id":"530cb3eefb2b4301af84474b78f86f06"}}

The `[redacted]` in the timestamp comes from the digit masking used before `correlation_id` and `timestamp` were
exempted. That change was made before step 3, as the step 3 excerpt shows.

### Step 3: 10 households (batch `fef4c714-0de5-4085-9e1d-ebe3eb70dfaf`)

| | |
| --- | --- |
| File | `nsipa_test_10_households.xlsx`: 42 rows, 10 households, 42 valid, 0 held |
| Message | 1, format `records`, 59,386 bytes, `CCTDB-1797842830774-bcca4d99642b` |
| HTTP | 200, 1,422 ms, try 1 |
| Ack | `ack_status` ACK, `correlation_id` `6078a1b711ee4e4ea02fd6ed9fef8ad4`, error code and message empty |
| Delivery | ACCEPTED, 0 manual and 0 automatic resends |
| Reconcile | received 42, loaded 42, refused 0, pending 0, not sent 0, balanced. Batch RECONCILED |
| Timings | uploaded 08:46:34, approved 08:47:07, loading 08:47:11, RECONCILED 08:47:17 (10 s after approval) |

Response excerpt:

    {"message":{"ack_status":"ACK","timestamp":"2026-12-21T08:47:15.951403","error":{"code":"","message":""},"correlation_id":"6078a1b711ee4e4ea02fd6ed9fef8ad4"}}

### Step 4: 1,000 records (batch `e02d668c-918b-4ef1-ba1b-ad2115091bf8`)

5 messages were sent with the pool at 2. Every message's size is exactly the size the dry run predicted (section 2).

| Message | Households | Members | Bytes | HTTP | Duration | Finished | Ack correlation ID | Result |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 50 | 216 | 307,299 | 200 | 5,867 ms | 06:36:37 | `f1f97189b16c43c8a6ed7ec4acacc5eb` | ACCEPTED, try 1 |
| 2 | 50 | 200 | 291,347 | 200 | 5,949 ms | 06:36:38 | `67f064672f4345ac9cae17f797e87fe0` | ACCEPTED, try 1 |
| 3 | 50 | 191 | 282,110 | 200 | 5,151 ms | 06:36:44 | `9e425665f4c6406e8562825d21d27b26` | ACCEPTED, try 1 |
| 4 | 50 | 207 | 294,632 | 200 | 6,480 ms | 06:36:46 | `c7e0d4da858a468fb3d29cc04b65f0d4` | ACCEPTED, try 1 |
| 5 | 43 | 186 | 258,733 | 200 | 4,603 ms | 06:36:51 | `97e4f5a8112e4f02a31e47a4dfd2a8bd` | ACCEPTED, try 1 |

- **Reconcile:** received 1,000, loaded 1,000, refused 0, pending 0, not sent 0, balanced. Batch RECONCILED.
- **Timings:** approved 06:36:24, load run started 06:36:25, 5 messages packed by 06:36:29 (LOADING), RECONCILED
  06:36:51. That is 27 s from approval, of which about 22 s was sending.
- **Answers:** every answer had the step 2 shape: `ack_status` ACK, an empty error and a correlation ID.

### Totals

| Batches | Messages | Households | People | Refused | Pending | Resends |
| --- | --- | --- | --- | --- | --- | --- |
| 3 | 7 | 254 | 1,046 | 0 | 0 | 0 |

**No household reached the registry twice.** Across the 3 batches, the 254 ACCEPTED delivery households have 254
distinct serials and 254 distinct content hashes. There are 0 CONFIRMATION_PENDING deliveries.

DAGs after the run: `cct_load` unpaused, and `cct_retry`, `cct_send_retry` and `cct_trigger_reconciler` still
paused. These stay paused until the owner says otherwise.

## Appendix: the 1-household message (signature masked)

`POST https://staff-nsr.openg2p.dpiforall.com/partner/ingest_data?data_model=CCT_DATABRIDGE_INTAKE&register_id=a0000000-0000-4000-8000-000000000002&intake_form_id=c1000000-0000-4000-8000-000000000002`
with `Content-Type: application/json`, 4,687 bytes (compact JSON, as sent; shown indented here). Built from the
staged records of batch `e02d668c-…` with the dry run's settings; byte-identical to HH-633288's entry in message 2.
This is the dry run's example from before the files were replaced. The household actually sent in step 2 was the
fresh HH-753461 (6,346 bytes).

```json
{
  "header": {
    "message_id": "CCTDB-1797675513584-d6ad0574a2c3",
    "sender_id": "CCT_DATABRIDGE",
    "timestamp": "2026-12-19T10:18:33Z"
  },
  "signature": "***",
  "message": {
    "internal_record_id": "UPL-41a2f4a25469d1a5766b",
    "nsr_household_serial": "HH-633288",
    "state_name": "Sokoto",
    "lga_name": "Sokoto North",
    "ward": "Sarkin Adar",
    "sponsor": "DEVELOPMENT_PARTNER",
    "consent": "YES",
    "enumerator": "Chiamaka Chukwu",
    "community": "Sarkin Adar Community",
    "individual_sn": "HH-633288",
    "hhaddress": "30 Station Road, Sarkin Adar, Sokoto North",
    "latitude": 13.0828,
    "longitude": 5.26786,
    "accuracy_m": 13,
    "total_heads": 3,
    "roof_dwelling": "Palm leaves_Raffia_Thatch",
    "floor_dwelling": "Plank",
    "num_room": 2,
    "drink_dwelling": "Tube Well_Borehole",
    "toilet_dwelling": "Bucket",
    "light_dwelling": "Generator",
    "cook_dwelling": "Charcoal",
    "livelihoods": "Informal trade/services",
    "anyshocks": "NO",
    "health_insurance": "NO",
    "hh_items_list": "YES",
    "radio": "YES",
    "radio_num": "1",
    "television": "YES",
    "television_num": "1",
    "generator": "YES",
    "generator_num": "1",
    "mobilephone": "YES",
    "mobilephone_num": "3",
    "touchlight": "YES",
    "touchlight_num": "2",
    "kerosenestove": "YES",
    "kerosenestove_num": "1",
    "landphone": "NO",
    "landphone_num": "0",
    "housecurrent": "YES",
    "housecurrent_num": "1",
    "houseelsewhere": "NO",
    "houseelsewhere_num": "0",
    "landforhousing": "NO",
    "landforhousing_num": "0",
    "farmland": "NO",
    "farmland_num": "0",
    "bird": "NO",
    "birdn": "0",
    "goat": "NO",
    "goatn": "0",
    "cattle": "NO",
    "cattlen": "0",
    "bicycle": "NO",
    "bicycle_num": "0",
    "motocycle": "NO",
    "motocycle_num": "0",
    "car": "NO",
    "car_num": "0",
    "canoe": "NO",
    "canoe_num": "0",
    "boat": "NO",
    "boat_num": "0",
    "video_dvd": "NO",
    "video_dvdn": "0",
    "iron_electric": "YES",
    "iron_electricn": "1",
    "iron_charcoal": "YES",
    "iron_charcoaln": "2",
    "fan": "YES",
    "fan_num": "2",
    "air_conditioner": "NO",
    "air_conditionern": "0",
    "refrigerator": "NO",
    "refrigerator_num": "0",
    "freezer": "NO",
    "freezer_num": "0",
    "furniture_sofa": "YES",
    "furniture_sofan": "2",
    "furniture_table": "YES",
    "furniture_tablen": "1",
    "hifi": "NO",
    "hifi_num": "0",
    "mattress": "YES",
    "mattress_num": "4",
    "bed": "YES",
    "bed_num": "1",
    "computer": "NO",
    "computer_num": "0",
    "wash_machine": "NO",
    "wash_machinen": "0",
    "household_members": [
      {
        "surname": "Sani",
        "firstname": "Auwal",
        "relationship": "HEAD",
        "sex": "MALE",
        "year": 1992,
        "month": 1,
        "day": 6,
        "age": 34,
        "maritalstatus": "WIDOWED",
        "birthcertificate": "YES",
        "validnin": "YES",
        "validnintype": "NIN",
        "nin": "99470898768",
        "ninsurname": "Sani",
        "ninfirstname": "Auwal",
        "contactno": "+2347113633104",
        "bank_name": "Infinity_MFB",
        "accountname": "Auwal Sani",
        "accountno": "5162301983",
        "bvn": "22121696474",
        "b5labour": "Self-employed (NonAgric)",
        "b6labour": "Public administration and defence; compulsory social security",
        "public": "Administration of the State and the economic and social policy of the community",
        "educationalqualification": "Senior Secondary",
        "currentlyenrolledinschl": "NO",
        "outofschoolgrade": "SSS 2",
        "benefitfromhealthcare": "YES",
        "howfarishealthcentre": "Within (less than 15 mins)",
        "disability": "NO",
        "seeing": "No, no difficulty",
        "hearing": "No, no difficulty",
        "walking": "Yes, some difficulty",
        "remembering": "No, no difficulty",
        "selfcare": "No, no difficulty",
        "communication": "No, no difficulty",
        "chronicallyill": "NO",
        "socialnetwork_label": "YES",
        "cooperative": "NO",
        "religiousgroup": "YES",
        "businessgroup": "NO",
        "agegroup": "NO",
        "other_social_group": "YES",
        "othergroup": "Okada riders union"
      },
      {
        "surname": "Sani",
        "firstname": "Zakari",
        "relationship": "CHILD",
        "sex": "MALE",
        "year": 2020,
        "month": 8,
        "day": 10,
        "age": 6,
        "birthcertificate": "YES",
        "validnin": "NO",
        "b5labour": "Pupil_student",
        "educationalqualification": "None",
        "currentlyenrolledinschl": "YES",
        "grade": "Primary 1",
        "howfarisschoolenrolled": "Within (less than 15 mins)",
        "benefitfromhealthcare": "YES",
        "howfarishealthcentre": "Far off (31+mins)",
        "disability": "NO",
        "seeing": "No, no difficulty",
        "hearing": "No, no difficulty",
        "walking": "No, no difficulty",
        "remembering": "No, no difficulty",
        "selfcare": "No, no difficulty",
        "communication": "No, no difficulty",
        "chronicallyill": "NO"
      },
      {
        "surname": "Sani",
        "firstname": "Isa",
        "othername": "Yusuf",
        "relationship": "CHILD",
        "sex": "MALE",
        "year": 2012,
        "month": 9,
        "day": 19,
        "age": 14,
        "maritalstatus": "NEVER_MARRIED",
        "birthcertificate": "YES",
        "validnin": "YES",
        "validnintype": "NIN",
        "nin": "99256209065",
        "ninsurname": "Sani",
        "ninfirstname": "Isa",
        "ninothername": "Yusuf",
        "b5labour": "Pupil_student",
        "educationalqualification": "Primary",
        "currentlyenrolledinschl": "YES",
        "grade": "JSS 3",
        "howfarisschoolenrolled": "Far off (31+mins)",
        "benefitfromhealthcare": "YES",
        "howfarishealthcentre": "Close by (16-30mins)",
        "disability": "NO",
        "seeing": "No, no difficulty",
        "hearing": "No, no difficulty",
        "walking": "No, no difficulty",
        "remembering": "No, no difficulty",
        "selfcare": "No, no difficulty",
        "communication": "No, no difficulty",
        "chronicallyill": "NO"
      }
    ]
  }
}
```
