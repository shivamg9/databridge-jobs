# NSIPA Registry TEST run

The first real send from DataBridge: the 1,000-record test file, to the NSIPA Registry TEST environment.

**Status: prepared, not run.** The TEST environment is down until Monday. Nothing has been sent to it: no record, no
request to the ingestion endpoint, no preflight. Everything below "Monday's run" is still to do.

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
| `tests/data/nsipa/nsipa_test_1_household.xlsx` | 1 (HH-633288) | 3 | the first household of the 1,000-record file |
| `tests/data/nsipa/nsipa_test_10_households.xlsx` | 10 | 41 | the first 10 households |
| batch `e02d668c-…` (already ingested) | 243 | 1,000 | `upload_dataset_1000_records.xlsx` |

Both small files are the source workbook with the other households' rows removed: same sheets, same 133 columns,
rows identical to the source (checked with the pipeline's own reader).

**The same households are sent more than once.** HH-633288 goes in all three steps, the other 9 of the first 10
in steps 2 and 3. DataBridge checks duplicates within one file only, and with the idempotency header off the
registry has nothing to recognise a repeat by: each batch gives its messages new IDs. Expect HH-633288 to reach
the registry three times. If the registry refuses repeats, step 3 shows 10 refused households: that is this, not a
fault. To avoid it, skip step 2, or ask the registry team how repeats are treated.

## 4. Monday's run

Commands run from `databridge-jobs` (Git Bash: `export MSYS_NO_PATHCONV=1` first). `scheduler` below is
`docker compose exec -T airflow-scheduler`. Two people are needed: an Operator uploads, a different person approves
(maker-checker).

### Step 0: before anything

1. Stack healthy: `docker compose ps` in databridge-jobs and databridge-be.
2. The leftover stub-test batches must not reach the registry. On Friday: 2 APPROVED (never loaded), 22 Pending
   approval, 3 Partially loaded with 14 Confirmation pending deliveries, 1 Received, 1 Landed. Decide what to do
   with them before unpausing anything (rejecting or stopping a batch is recorded in the audit log and cannot be
   undone). While they exist: do **not** unpause `cct_trigger_reconciler` (it would load the 2 APPROVED batches),
   approve no batch but the three below, and press no "Send again" on an old delivery.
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
   1 household, 3 valid members, 0 held.
2. The second person approves. The backend starts `cct_load`: 1 message, format `single`.
3. Check:
   - **HTTP status**: Send History, the delivery's attempts (`attempts[].http_status`), expected 200.
   - **Ack**: the delivery's `ack`: `ack_status` ACK, `status` succ, a `correlation_id`. Delivery ACCEPTED.
   - **Response body**: DataBridge stores the acknowledgement fields, not the raw body (see "Open points").
   - **Send History**: one row, ACCEPTED. Screenshot.
   - **Reconcile report** (batch page): received 1, loaded 1 household / 3 members, refused 0, pending 0; batch
     RECONCILED. Screenshot.
   - Ideally the registry team confirms HH-633288 arrived in the Household intake form.
4. **Stop** if the delivery is not ACCEPTED.

### Step 3: 10 households

Upload `tests/data/nsipa/nsipa_test_10_households.xlsx`, approve, and check the same things: 1 message (`records`,
10 households, 41 members), HTTP 200, ACK, received 10, loaded 10 / 41, refused 0, pending 0. **Stop** if anything is
not ACCEPTED.

### Step 4: 1,000 records (243 households)

Approve batch `e02d668c-918b-4ef1-ba1b-ad2115091bf8`. 5 messages (50, 50, 50, 50, 43 households), 2 at a time.
Watch Send History as they finish.

- **Stop at the first refusal** (REJECTED, or an ack with NACK/ERR), the first CONFIRMATION_PENDING, or a second
  retry in a row (HTTP 408/429/502/503 or timeouts). Then group the refused households' reasons (the reconcile
  report lists them with counts) and bring them to the owner before anything else.
- Increase the pool only if every message so far was ACCEPTED with normal response times, and only between
  batches. This batch has 5 messages, so 2 is enough for it.
- Expected end: RECONCILED, received 243, loaded 243 households / 1,000 members, refused 0, pending 0 (refusals of
  repeats from steps 2 and 3 aside: see section 3).

### Confirmation pending

A delivery whose outcome is unknown (a timeout after sending, a 5xx, a cut-off answer) becomes
CONFIRMATION_PENDING. **It is never sent again without the owner's say-so.** Not by DataBridge (no automatic
resend of a pending delivery), and not by anyone running this test: ask the registry team whether the households
arrived, then "Mark as received" if they did, or ask the owner before "Send again".

### Afterwards

Record in this document, in a "Results" section: for each step, the batch ID, timings (approval to RECONCILED,
each message's duration), HTTP statuses, acks, the reconcile report (received, loaded, refused, pending), any
registry-side refusals with their messages, and the Send History screenshots (`docs/img/nsipa-test-run/`).
Then pause `cct_load` again until the next planned send.

## 5. Open points for the owner

1. The leftover stub-test batches (step 0): reject or stop them, or leave them with the DAGs as described.
2. The raw response body is not stored, only the acknowledgement fields (action, status, reason code and message
   with long digit runs redacted, ack_status, correlation_id, error, response message ID). A non-JSON answer
   (an HTML error page) keeps only its HTTP status. If the smoke test should show the body, a redacted excerpt of it
   can be stored with each attempt before Monday.
3. Repeats of the first 10 households across the three steps (section 3).

## Appendix: the 1-household message (signature masked)

`POST https://staff-nsr.openg2p.dpiforall.com/partner/ingest_data?data_model=CCT_DATABRIDGE_INTAKE&register_id=a0000000-0000-4000-8000-000000000002&intake_form_id=c1000000-0000-4000-8000-000000000002`
with `Content-Type: application/json`, 4,687 bytes (compact JSON, as sent; shown indented here). Built from the
staged records of batch `e02d668c-…` with the dry run's settings; byte-identical to HH-633288's entry in message 2.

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
