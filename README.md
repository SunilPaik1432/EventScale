# EventScale
A high-concurrency backend for event organizers and customers. Designed and implemented by Sunil Paik with AI assistance; the baseline is preserved as an execution mode so the optimization delta can be reproduced.

## Quick start (Windows/Linux)
Python 3.12+ required. From the repository:
```bash
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
# Linux/macOS: source .venv/bin/activate
pip install -r requirements-dev.txt
python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```
Open http://127.0.0.1:8000/docs. The default SQLite database is for development and reproducible benchmarking. For PostgreSQL use `docker compose up --build`, or set `DATABASE_URL` to a PostgreSQL connection string. The compose file defaults to no email delivery; it can be enabled explicitly with valid credentials. Do not run stress tests against the real-email database.

PowerShell quick start: `powershell -ExecutionPolicy Bypass -File scripts/start.ps1 -Mode optimized`.

## API contract
All protected operations require `Authorization: Bearer <token>`. Use POST register then login. Roles are immutable in the demo; organizers can manage only events they own. Customers can access only their own bookings and notifications.

| Method | Path | Role |
|---|---|---|
| POST | /api/v1/auth/register | Public with registration code in production |
| POST | /api/v1/auth/login | Public |
| GET | /api/v1/auth/me | Authenticated |
| POST | /api/v1/events | Organizer |
| GET | /api/v1/events | Public |
| GET | /api/v1/events/{id} | Public |
| GET | /api/v1/organizer/events | Organizer |
| PATCH | /api/v1/events/{id} | Event owner |
| DELETE | /api/v1/events/{id} | Event owner (soft cancellation) |
| POST | /api/v1/events/{id}/bookings | Customer |
| GET | /api/v1/bookings/me | Customer |
| GET | /api/v1/bookings/{id} | Booking owner |
| GET | /api/v1/events/{id}/bookings | Event owner |
| GET | /api/v1/bookings/{id}/notification | Booking owner |
| GET | /api/v1/events/{id}/notifications/me | Customer who booked this event |
| GET | /health, /ready | Public |

Register body: `{"email":"your-email@example.com","password":"a-strong-password","role":"customer","registration_code":"<configured-demo-code>"}`. Omit code for local dev. Login returns a bearer token valid for one hour.
Create event body: `{"title":"Developer Conference","description":"API demo","location":"Mumbai","starts_at":"2030-01-01T12:00:00+05:30","capacity":100}`.
Book: `{"quantity":2}`, with required `Idempotency-Key: unique-request-id`. Repeating the same key and quantity returns the original booking; a different quantity returns 409. Same key may be reused for a different event or customer. Capacity conflicts/closed events return 409; missing data 404; missing/invalid credentials 401; wrong roles 403; invalid payload 422; overloaded optimized queue 503 with Retry-After. A 201 booking response means a durable database commit, **not** synchronous email delivery.

## Architecture
```mermaid
flowchart LR
  C[API clients] --> A[FastAPI + JWT/RBAC]
  A --> B{Booking mode}
  B -->|Baseline| T[One transaction per request]
  B -->|Optimized| Q[Bounded async booking queue]
  Q --> G[Group commit with savepoints]
  T --> D[(Database)]
  G --> D
  A --> D
  D --> O[Durable notification outbox]
  O --> W[Async email worker + lease + retry]
  W --> R[Resend HTTPS API]
  R --> I[Customer inbox]
```

```mermaid
sequenceDiagram
  participant C as Customer
  participant API as FastAPI (BatchWriter)
  participant DB as PostgreSQL (Pool) / SQLite
  participant W as Async Outbox Worker
  participant R as Resend API
  C->>API: POST /events/{id}/bookings (Idempotency-Key)
  API->>DB: BEGIN + SAVEPOINT + atomic sold update
  DB-->>API: Insert booking + outbox row (committed)
  API-->>C: 201 Created
  loop Background lease poll
    W->>DB: Claim pending/expired outbox job (FOR UPDATE SKIP LOCKED)
    W->>R: POST /emails (Idempotency-Key)
    R-->>W: 200 OK (provider_id)
    W->>DB: Mark state='sent' (or backoff / Retry-After on 429)
  end
```

## All design decisions and trade-offs
| Decision | Why / trade-off |
|---|---|
| FastAPI + Pydantic + OpenAPI | Typed validation and built-in interactive API documentation; no frontend because the brief is backend-only. |
| SQLite WAL locally, PostgreSQL on hosting | Zero external dependencies for reproducible experiments; persistent relational storage and row locks online. SQLite results cannot be advertised as PostgreSQL/cloud capacity. |
| SQL directly rather than ORM | Explicit transaction boundaries, row locking, conditional update and set-based SQL. Schema initialized idempotently at startup; future schema evolution should use versioned migrations. |
| Immutable customer/organizer roles | Simple RBAC with signed HS256 JWT, issuer/audience and expiry checks; own-event and own-booking checks. Registration is invite-code gated in production to reduce unauthorized email abuse; independently verified email/organizer invitations, token revocation and rate limits remain future work. |
| Scrypt + random salt | Memory-hard password hashing, no plaintext. JWT secret is generated by hosting platform. Require at least 32 characters. |
| No payment integration | Tickets are free reservations; payments/refunds, customer cancellations and pricing were not requested. Event deletion is logical cancellation; preserves booking history and sends cancellation notices. |
| Event updates use versions | Notification IDs contain event ID, revision, customer ID. Identical updates are no-ops; each changed revision notifies each distinct customer, not each ticket or booking. |
| No oversell | Enforce capacity and sold constraints in database. Serialize conflicting event writes with PostgreSQL row locks / SQLite BEGIN IMMEDIATE. Optimized conditional update additionally checks inventory. Booking creation and outbox row are transactional; rollback on failure. |
| Idempotency | Unique event/customer/key constraint; retries after client timeouts return the original booking and do not create duplicate notifications. Compare quantity on reuse. |
| Baseline mode | Conventional per-request database transaction (both modes use the same PostgreSQL pool), read inventory then update, insert confirmation job, commit; event update loops through unique recipients inserting one job at a time. Baseline is functional, correct, and deliberately not artificially slowed. |
| Optimized mode | Bounded FIFO async queue (default 4096 pending) and batches up to 64 with 3 ms collection window. Amortizes connection, write lock and commit overhead. SQLite and the PostgreSQL fallback use per-request savepoints; PostgreSQL default groups entries by event and performs set-based booking/outbox writes. Business failures do not block valid requests. Resolve request futures only after outer transaction commit. Queue rejection is explicit 503. PostgreSQL uses a lazy thread-safe `psycopg_pool.ConnectionPool` (`DB_POOL_MIN=1`, `DB_POOL_MAX=10`) with graceful shutdown. This introduces small batch delay, head-of-line risk and cross-event contention; one writer per process, future high-scale version would partition queues by event. |
| Conditional SQL inventory update | Rechecks availability at mutation rather than trusting a separate read. A row lock remains to keep idempotent retry check and event updates consistent. PostgreSQL bulk mode locks each event once per batch, queries relevant composite idempotency keys in one statement, performs one guarded inventory increment, and inserts bookings plus outbox rows in bulk; event IDs are locked in sorted order and requests within each event retain FIFO ordering. Set `POSTGRES_BOOKING_STRATEGY=savepoints` to return to the prior path without reverting the whole application. |
| Set-based fan-out | INSERT SELECT DISTINCT computes notification recipients in one statement; reduces N database round trips. Still creates one durable row per recipient per version; massive fan-outs would benefit from asynchronous chunking and provider batching. |
| Transactional outbox, not volatile background tasks | Business mutation and queued email are atomically committed. Worker claims a job in a short transaction, makes network call outside transaction, updates status separately. No Celery/Redis dependency. |
| Real Resend provider | HTTPS POST /emails with bearer credential and actual email payload; stores provider message ID on success. Missing credentials leave rows pending, not falsely sent. State 'sent' means provider accepted; inbox and provider logs are required to verify delivery. |
| Retry & recovery | 90s lease, five attempts, exponential backoff capped at 300s (respects Resend `Retry-After` header on HTTP 429); terminal client errors become dead jobs, 429/server/network failures retry. Aggregate outbox counts (`pending`, `sending`, `sent`, `dead`) and the active booking strategy are exposed on `/health`. Resend idempotency key reduces duplicates within provider retention; exactly-once across provider expiry cannot be guaranteed. |
| Worker colocated in API | Async processing on same free web service avoids extra paid worker. Outbox is persisted; sleeping/free instance pauses delivery until it wakes. Production should use separate always-on worker for strict delivery SLO. |
| Indexes and pagination | Index event owner/status, booking customer/event, outbox state; limit + cursor avoids unbounded list queries. |
| Error handling | Validate quantities, capacity, future timezone-aware start, ownership and cancellation; no hard-coded secrets. Global request deadlines are controlled by client/host, pending booking may still commit after timeout. |
| Hosting | Render blueprint declares free web service (`eventscale-api`, Singapore region) configured for external PostgreSQL (e.g., Neon) via `DATABASE_URL` (`sync: false`) and pooled connections; secrets go into dashboard. One server process for consistent group-commit behavior. Free resources have resource constraints and expiry/sleep policies; confirm dashboard before applying. |
| Testing and benchmarking | Two paths share same schema, authorization and outbox; isolated synthetic customers, same deadlines, same API/network and hardware. Worker disabled for benchmark to avoid spam and isolate booking/outbox throughput; live email separately tested. |
| Scope | No frontend, agents, payments, unnecessary caching, or fake benchmark errors. No performance claim beyond measured hardware/scenario. |

## Real email setup (required for assignment)
1. Create a sending-only API key in [Resend Dashboard](https://resend.com/api-keys); verify a sender domain in [Domains](https://resend.com/domains). Use addresses you own/control while demonstrating.
2. Set `RESEND_API_KEY`, `EMAIL_FROM` (e.g. `EventScale <tickets@your-verified-domain>`), `EMAIL_WORKER=1`. Never commit credentials. Render dashboard must include these variables. See https://resend.com/docs/api-reference/emails/send-email and https://resend.com/docs/dashboard/emails/idempotency-keys.
3. Set `JWT_SECRET` (32+ chars), `REGISTRATION_CODE` (12+ chars), `APP_ENV=production` and persistent `DATABASE_URL`.
4. After deployment, run `python scripts/demo.py https://YOUR-DEPLOYED-API --organizer-email YOUR_ORGANIZER_ADDRESS --customer-email YOUR_CUSTOMER_ADDRESS`. Script asks for code/password privately. It calls deployed APIs, validates idempotency, changes location, polls both email jobs. Open actual customer inbox and provider log to show receipt. Provider acceptance is not actual inbox delivery until confirmed.

## Deployment
Use `render.yaml` Blueprint with a free web service and an external persistent PostgreSQL database; secret values are requested in Render. To use already-provisioned external PostgreSQL, use a web service with `pip install -r requirements.txt` / `uvicorn app.main:app --host 0.0.0.0 --port $PORT` and manually supply `DATABASE_URL`. Keep one Uvicorn worker initially. Production registration code is mandatory. See [Render Blueprint specification](https://render.com/docs/blueprint-spec). For a private repository, grant Render Git deployment credentials access only to this repo. 
**Deployment verified on December 20, 2026 (IST):** Render Singapore free web service, private GitHub main, external PostgreSQL, active `optimized` mode. [Live API](https://eventscale-api-rnpk.onrender.com) · [Swagger](https://eventscale-api-rnpk.onrender.com/docs) · [Readiness](https://eventscale-api-rnpk.onrender.com/ready) · [Health](https://eventscale-api-rnpk.onrender.com/health). The deployed commit `1efac4c` was live; `/ready` returned 200 and `/health` returned `status: ok`, `mode: optimized`, `email_configured: true`. Both background notifications were accepted by Resend and received in the recipient’s Gmail inbox; see the live acceptance evidence below. The free instance may sleep and briefly return an unavailable response during wake-up; keep the instance warm before the recording.

## Tests and stress
```bash
# Both modes, fresh temporary databases (Windows example: $env:BOOKING_MODE="baseline")
BOOKING_MODE=baseline python -m unittest discover -s tests -v
BOOKING_MODE=optimized python -m unittest discover -s tests -v
python -m benchmarks.stress --levels 50,100,250,500,750,1000 --updates 5,15,30,60 --repeats 2
```
The benchmark launches real Uvicorn HTTP servers, creates fresh databases per trial, uses distinct synthetic customer IDs and JWTs, and verifies inventory consistency. Client deadline is 2s; SLA at least 99% requests complete and successful p95 <= 1s. A timed-out request may still commit; retry with same idempotency header. See [performance results](benchmarks/results.json), [PERFORMANCE_REPORT.md](PERFORMANCE_REPORT.md), and [DEMO_SCRIPT.md](DEMO_SCRIPT.md).
CI is configured for both modes against SQLite and PostgreSQL; the initial four-job CI matrix passed ([run](https://github.com/SunilPaik1432/EventScale/actions/runs/50579980912)). Additional local tests use isolated SQLite and actual PostgreSQL 16.2 databases; see the reliability matrix below. Hosting readiness and the live booking/update acceptance test passed; see the real-provider evidence below.

### Measured performance delta (original reproducible benchmark)

| Metric | Baseline | Optimized |
|---|---:|---:|
| Highest tested concurrency meeting strict SLA in both repeats | 250 | 500 |
| Successful responses at 1,000 simultaneous requests, two repeats | 515 / 2,000 | 2,000 / 2,000 |
| Mean p95 at 500 simultaneous requests | 1,692.32 ms | 693.71 ms |

The measured strict-SLA concurrency doubled; mean p95 at 500 fell by about 59%. These are local SQLite HTTP measurements, not a claim of Render/Neon capacity. Keep email disabled in stress scenarios and show real email delivery separately. Run the commands in the demo guide while recording; show actual timed-out requests and successful responses, not just a narrated chart.


### Live acceptance test — December 20, 2026

A real deployed HTTP test registered an organizer and customer, authenticated both, created an event with five tickets, rejected customer event editing and organizer booking with HTTP 403, accepted a two-ticket booking with HTTP 201, replayed the same idempotency key without an extra booking, rejected an over-capacity booking with HTTP 409, and updated the event venue from Mumbai to Pune with HTTP 200. The final public event response independently returned `capacity: 5`, `sold: 2`, `available: 3`, `version: 2`. Event ID: `7508c4170c71434792c9e1802381b59b`; booking ID: `92e87e93d4af4039b1785e1d20cf9bca`.

**Both real background emails accepted by Resend:** the booking confirmation and event-update notification reached `sent` status through the deployed API. Independently checked health: `{"status":"ok","mode":"optimized","email_configured":true,"outbox":{"pending":0,"sending":0,"sent":2,"dead":2}}`. Two earlier jobs correctly became dead after the provider reported HTTP 403: Resend’s `onboarding@resend.dev` testing domain only permits sending to the account’s own registered address. Retesting with that account address succeeded without changing application code or deleting failed-job history. `sent` is provider acceptance; final inbox delivery was independently confirmed from the recipient’s two Gmail screenshots on December 20, 2026 at 14:46 IST: the booking confirmation reported two tickets and Mumbai, and the event-update email reported Pune and revision 2 for the same demo event. For unrestricted recipient delivery, verify an owned domain in Resend and set `EMAIL_FROM` to a sender on it; the current deployed demo is restricted to the registered account address. No API keys, registration codes or customer credentials are exposed.


## PostgreSQL optimization — measured second iteration (December 20, 2026)

The first optimized writer amortized transaction commits but still repeated event locking, idempotency lookup, inventory mutation, booking insert and outbox insert for every request. On PostgreSQL, database round trips limited gains. The new bulk path retains the FIFO async queue, row-level locking and transactional outbox, but groups a batch by event. For each event it locks inventory once, loads only the batch's idempotency keys, evaluates business outcomes in request order, updates the total sold once, and inserts new bookings and outbox rows using parameterized multi-value SQL. Only committed outcomes are released. Sorted event-lock acquisition prevents inconsistent lock order across events; unexpected database errors roll back the entire batch, while expected conflicts are isolated in memory. PostgreSQL fallback: `POSTGRES_BOOKING_STRATEGY=savepoints`; SQLite retains its previous savepoint writer. `/health` reports the active `booking_strategy`.

**Measured results on real PostgreSQL 16.2 (local isolated loopback, same host/client, same pool min 1/max 10, one Uvicorn process, 2s client deadline, 2 repeats).** The original snapshot was GitHub main `fd38606` (same application code as deployment `1efac4c`); a second experiment used the bulk implementation. These are separate sequential runs, not a cloud capacity claim. Strict SLA: ≥99% HTTP success and successful p95 ≤1000 ms in both repeats.

| Concurrent booking requests per trial | Baseline successes / total | First optimized (savepoints) | New PostgreSQL bulk | Bulk p95 (two repeats) |
|---:|---:|---:|---:|---:|
| 100 | 200/200 | 200/200 | 200/200 | 151.25 / 215.72 ms |
| 250 | 500/500 | 500/500 | 500/500 | 479.28 / 435.58 ms |
| 500 | 521/1000 | 775/1000 | **1000/1000** | 966.31 / 763.61 ms |
| 750 | 348/1500 | 640/1500 | **1500/1500** | 1029.71 / 1082.51 ms |
| 1,000 | 150/2000 | 448/2000 | **2000/2000** | 1499.17 / 1766.31 ms |
| 1,500 | 1/3000 | 0/3000 | 481/3000 | n/a / 1996.11 ms |

- **Strict-SLA tested concurrency: 100 → 500 (5×).** At 750 and 1000, every bulk response completed but p95 was over 1 second; 1500 overwhelmed the setup, so 1000 is not a strict-SLA claim. Baseline at 500 had 479 timeouts vs bulk zero. Mean p95 at 500: 1934.79 → 864.96 ms (55.3% decrease).
- **Event-update optimization:** with 500 distinct booked customers, 30 simultaneous updates per trial produced 60/60 successful responses over two optimized runs versus 19/60 baseline. Each completed run committed 30 revisions and exactly 15,000 update jobs. At 60 updates, 120/120 optimized responses vs 17/120 baseline; each trial committed 30,000 jobs, but the strict p95 SLA was not met in both optimized repeats. The update SQL is unchanged by the booking bulk path.
- **All 56 PostgreSQL trials audited:** no inventory inconsistencies, no missing booking jobs, and expected event-update fan-out counts matched. A request timing out at the client can still commit server-side; raw results explicitly count commits after client failures. Never retry with a fresh idempotency key if the outcome is unknown.
- **61 passing tests, 3 expected skips** across a 4-job local matrix, SQLite and PostgreSQL × baseline and optimized (16 discovered per job); PostgreSQL bulk-specific case runs only in the eligible job. Added tests cover transaction rollback on outbox insertion failure, update/fanout atomicity, concurrent version and distinct recipient fanout, worker claim exclusivity, expired-lease fencing, provider 429 Retry-After/403 terminal classification, JWT tampering/expiry/audience, and same-batch multi-event FIFO, sold-out and idempotency behavior.

Raw evidence: [original PostgreSQL matrix (40 trials)](benchmarks/postgres-original-results.json), [bulk PostgreSQL matrix (16 trials)](benchmarks/postgres-bulk-results.json), [reproducible stress script](benchmarks/postgres_stress.py), [reliability tests](tests/test_reliability.py), [local matrix log](tests/reliability-matrix.log). SHA-256 application-file fingerprints are in each report. Email worker disabled ONLY for synthetic stress/testing (no outbound mail). The deployed real-email acceptance test is documented above. To reproduce on Linux:

```bash
pip install -r requirements-dev.txt pgserver==0.1.4
python -m benchmarks.postgres_stress --strategy savepoints --levels 100,250,500,750,1000,1500 --updates 5,15,30,60 --repeats 2 --output benchmarks/postgres-repeat-original.json
python -m benchmarks.postgres_stress --strategy bulk --mode optimized --levels 100,250,500,750,1000,1500 --updates 30,60 --repeats 2 --output benchmarks/postgres-repeat-bulk.json
```

The script creates a disposable local cluster and fresh database for each trial, uses synthetic `example.invalid` customers, and never reads the production database URL or calls Resend. PostgreSQL binaries from an existing installation can be used via `--pg-bin`. For production, measure a separate authorized hosted staging instance with representative compute, network, connection pool and provider rate limits. Current free Render + Neon deployment cannot inherit the local capacity numbers. Before increasing pool or worker count, measure connection budget, queue delay, contention and CPU; bulk writes reduce DB write round trips, but a single process and hot-event row lock still bound scale. A verified custom Resend sender domain remains necessary for arbitrary real customer recipients.

**Bulk release deployment verified (December 20, 2026 IST):** [PR #1](https://github.com/SunilPaik1432/EventScale/pull/1) passed 8/8 CI checks and was merged as `ce7ff13`. Render deploy `dep-dcjq50s9v7es73aqro30` reached `live`; [health](https://eventscale-api-rnpk.onrender.com/health) returned `status: ok`, `mode: optimized`, `booking_strategy: bulk-postgres`, `email_configured: true`, and unchanged outbox counts `pending=0, sending=0, sent=2, dead=2`. [Readiness](https://eventscale-api-rnpk.onrender.com/ready) returned `status: ready`. The earlier real inbox results are from the preceding release; rerun the live acceptance script to verify booking and email on this new release. No hosted load test or new outbound email was performed during this rollout.

## Optional Brevo email transport (no purchased domain)
Resend remains the default provider and its previously verified configuration is retained. Brevo is an optional transactional HTTP API provider using the same persistent outbox and lease/retry policy. This allows testing with a verified individual sender; Brevo may replace the free-mail From address with its own compliant sending address. This is not a guarantee of delivery, account approval, or unlimited recipients. Brevo's free plan has a daily sending limit; confirm account activation, sender verification, and deliverability before switching.
- In Brevo, verify the sender under Settings → Senders, Domains, IPs. Generate a new API key, store it in Render's secret environment settings, never commit it.
- Configure `BREVO_API_KEY`, `BREVO_SENDER_EMAIL` (verified address), optionally `BREVO_SENDER_NAME=EventScale`, and set `EMAIL_PROVIDER=brevo` only after the account is activated. Keep `EMAIL_WORKER=1`. Resend rollback: set `EMAIL_PROVIDER=resend` with its existing credentials, preferably after the outbox drains. `/health` reports the selected `email_provider` and whether credentials are configured; it does not verify deliverability.
- Brevo endpoint: `POST https://api.brevo.com/v3/smtp/email`, `api-key` header, sender and recipients in structured JSON, subject and text content, and stable deterministic UUID in the provider idempotency header map. Persist the returned `messageId` on accepted sends. The provider's deduplication window is finite; exactly-once delivery cannot be guaranteed.
- Deliberately no automatic provider failover after a timeout, as a request may have been accepted. A duplicate-parameter response is recorded for manual reconciliation rather than fabricating a provider message ID. Backoff and terminal 4xx behavior remains consistent with the existing outbox. Credentials are never returned or logged.
- **Local verification:** 85 passing test executions and 3 expected skips across SQLite/PostgreSQL × baseline/optimized; six additional Brevo contract cases check the request payload, stable ID across retries, provider ID, HTTP 429 Retry-After, terminal 403, duplicate reconciliation, timeout without cross-provider failover, and malformed success. Mock transport only; real Brevo inbox test remains separate and is required before claiming live delivery. See [Brevo API reference](https://developers.brevo.com/reference/send-transac-email), [idempotency documentation](https://developers.brevo.com/docs/heterogenous-versions-batch-emails), and [provider tests](tests/test_brevo.py).
