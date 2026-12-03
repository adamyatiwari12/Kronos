# Kronos — Distributed Job Scheduler

Kronos is a PostgreSQL-backed distributed job scheduler in Python. It supports concurrent workers, crash recovery, dependency ordering, and per-job timelines.

**[Kronos demo](https://adamyatiwari12.github.io/Kronos/)** · **[GitHub](https://github.com/adamyatiwari12/Kronos)**

The static demo is the intended résumé link once [GitHub Pages is deployed](#static-demo). It opens with a recorded StaySync run where ten property admins request complaint recommendations at once. The sales CSV beneath it shows how Kronos handles dependent jobs.

### Interview walkthrough

1. Click **Replay the 10 requests**. Five PGs send two requests each. Five worker processes with two slots each run all ten jobs concurrently.
2. Follow the two jobs on the stopped worker. Kronos requeues each job with its original ID. Replacement workers finish both, and StaySync saves ten recommendations.
3. Run the sales CSV workflow if asked about job dependencies. The sales report waits for CSV validation, then totals the accepted rows.

The recorded run uses the real StaySync and Kronos APIs, disposable databases, and a simulated AI provider. Its timings measure this setup. The sales jobs pause briefly so their running states are visible.

### Run the StaySync workload locally

With StaySync checked out alongside Kronos and its backend dependencies installed, activate Kronos's Python environment and put `node`, `mongod`, `initdb`, and `pg_ctl` on your path.

```bash
bash scripts/with-local-postgres.sh python benchmark/staysync_burst.py --staysync ../StaySync --crash-worker
```

The runner sends ten requests through StaySync with ten property-admin sessions. It checks that a repeated request returns the existing job, that the public Kronos API cannot read private jobs, and that each recommendation cites evidence from its own PG. With `--crash-worker`, it stops one test worker and verifies that the interrupted jobs finish on a different worker. Add `--output /tmp/staysync-burst.json` to save a replay.

### Connect the two services

StaySync owns complaints, authorizes property admins, and stores recommendations. Kronos owns job IDs, status, and attempts. The queue stores PG, complaint, and request identifiers. Workers invoke StaySync’s triage service over an authenticated callback. StaySync loads the complaint context.

| Service | Configuration |
| --- | --- |
| StaySync backend | `KRONOS_URL` points at Kronos. Set `KRONOS_SERVICE_TOKEN` and `STAYSYNC_WORKER_TOKEN`. |
| Kronos API | Set the same `KRONOS_SERVICE_TOKEN` as StaySync. |
| Kronos workers | `STAYSYNC_API_URL` points at StaySync. Set the same `STAYSYNC_WORKER_TOKEN` as StaySync. |

Use private service addresses for the two server-to-server calls. Run `init_db.py` before restarting Kronos against an existing database. Compose defaults to five worker processes and two slots each. Set `WORKER_REPLICAS` and `WORKER_THREADS` to match your AI provider limits. Ten admins can queue ten jobs even with fewer than ten slots. Extra jobs wait for a worker.
---

## What makes this interesting

Most job queue tutorials stop at "submit a job, run it, done." Kronos goes further:

- **Concurrent claims** use PostgreSQL row locks and `SKIP LOCKED` to give one worker each pending job.
- **Crash recovery** requeues interrupted jobs with attempts remaining and moves exhausted jobs to the dead-letter queue.
- **Job timelines** commit worker transitions and events together. View them at `GET /jobs/{id}/timeline`.
- **Multi-threaded workers** — each worker process runs a `ThreadPoolExecutor` (default: 4 threads) with a `threading.Semaphore` for backpressure and per-thread DB connections to eliminate cross-thread contention
- **Job dependency graphs** — jobs can declare dependencies on other jobs. A job only becomes claimable once all its dependencies have succeeded
- **Dead letter queue** — jobs that exhaust retries are moved to a DLQ with full attempt history. Replay any dead job via `POST /dead-jobs/{id}/replay`
- **Token bucket rate limiter** — submission endpoint enforces configurable RPS limits with HTTP 429 and `retry_after_ms` responses

---

## Architecture

### Logical architecture (how the system works)

```
┌─────────────┐         ┌──────────────────────────────────────┐
│   Client    │──POST──▶│           FastAPI (api/main.py)       │
└─────────────┘         │  /jobs  /metrics  /dead-jobs          │
                        │  /jobs/{id}/timeline                  │
                        └──────────────┬───────────────────────┘
                                       │
                              ┌────────▼────────┐
                              │   PostgreSQL     │
                              │  jobs            │
                              │  job_events      │
                              │  job_dependencies│
                              │  dead_jobs       │
                              │  worker_heartbeats│
                              └──────┬───────────┘
                                     │
                     ┌───────────────┼───────────────┐
                     │               │               │
             ┌───────▼──────┐        │      ┌────────▼─────┐
             │    Worker     │        │      │   Watchdog   │
             │  4 threads    │        │      │ polls every  │
             │  + heartbeat  │       ...     │    10s       │
             └──────────────┘               └──────────────┘
```

### Deployment architecture (how it runs on Render)

Normally this system requires three separate servers — one each for the API, Worker, and Watchdog — which would require paid Background Worker instances on Render. Instead, all three processes run inside a single free Web Service container, coordinated by a `start.sh` entrypoint:

```
┌─────────────────────────────────────────────────┐
│           Render Web Service (Docker)            │
│                                                  │
│   start.sh                                       │
│   ├── python init_db.py        ← runs first      │
│   │   └── creates all tables if not exist        │
│   ├── python worker/worker.py &   ← background   │
│   ├── python worker/watchdog.py & ← background   │
│   └── uvicorn api.main:app     ← foreground      │
│                                    (keeps alive) │
└──────────────────────┬──────────────────────────┘
                       │
              ┌────────▼────────┐
              │ Render PostgreSQL│
              │  (free tier)     │
              └─────────────────┘
```

**Boot sequence:** Container starts → `init_db.py` creates tables safely (idempotent) → Worker spawns in background → Watchdog spawns in background → FastAPI starts in foreground and opens the port. If FastAPI exits, the container stops — keeping the worker and watchdog tied to its lifecycle.

**Request flow:** Client submits a job → API inserts with `status=pending` → Worker claims using `SKIP LOCKED` → Executes → Watchdog monitors heartbeats and re-queues orphaned jobs.

---

## The core mechanism: SKIP LOCKED

The entire concurrency guarantee rests on a single SQL pattern:

```sql
BEGIN;

SELECT * FROM jobs
WHERE status = 'pending'
  AND attempts < max_attempts
  AND NOT EXISTS (
    SELECT 1 FROM job_dependencies d
    JOIN jobs dep ON d.depends_on_job_id = dep.id
    WHERE d.job_id = jobs.id AND dep.status != 'succeeded'
  )
ORDER BY priority DESC, created_at ASC
FOR UPDATE SKIP LOCKED
LIMIT 1;

UPDATE jobs
SET status = 'claimed', worker_id = $1, claimed_at = now()
WHERE id = $2;

COMMIT;
```

`FOR UPDATE` locks the selected job row. `SKIP LOCKED` lets other workers look for another eligible row. The claim transaction updates the row and records the event together.

A handler can run again after recovery, including when a worker performed an external side effect before it recorded completion. Handlers that write to external systems should make those writes idempotent. Worker transitions check the recorded worker ID and claim timestamp so a reassigned worker cannot overwrite a newer claim.

---

## Fault tolerance: the watchdog

Every worker runs a background `threading.Thread` that writes to `worker_heartbeats` every 5 seconds:

```sql
UPDATE worker_heartbeats
SET last_seen = now(), active_threads = %s
WHERE worker_id = %s
```

The watchdog process polls every 10 seconds for workers that have gone silent:

```sql
SELECT * FROM worker_heartbeats
WHERE last_seen < now() - interval '15 seconds'
AND status = 'active'
```

In one transaction, the watchdog marks the worker dead and requeues its interrupted claims, running jobs, and retries with attempts remaining. It records a terminal failure and dead-letter entry for each job that exhausted its attempt budget.

The defaults are a five-second heartbeat interval, a 15-second heartbeat timeout, and a 10-second watchdog polling interval. Recovery time depends on the age of the last heartbeat, the poll schedule, and database availability.

Run the crash, stale-claim, and dependency integration tests against an isolated local PostgreSQL database. The helper requires `initdb` and `pg_ctl` on your path.

```bash
bash scripts/with-local-postgres.sh python -m unittest discover -s tests -v
```

Set `KRONOS_RECORDING_PATH` to export the recovery timeline recorded during the test. The bundled recording was captured locally with shorter heartbeat settings for the integration tests.

---

## Multi-threaded workers

Each worker process runs a `ThreadPoolExecutor` with configurable concurrency:

```python
WORKER_THREADS = int(os.getenv("WORKER_THREADS", 4))

executor = ThreadPoolExecutor(max_workers=WORKER_THREADS)
semaphore = threading.Semaphore(WORKER_THREADS)

while running:
    semaphore.acquire()  # backpressure — don't claim if all threads busy
    job = claim_job(conn)
    if job:
        future = executor.submit(execute_job, job)
        future.add_done_callback(lambda f: semaphore.release())
    else:
        semaphore.release()
        time.sleep(POLL_INTERVAL)
```

Each thread gets its own DB connection from the pool — no connection sharing across threads. The `Semaphore` enforces backpressure: the main loop won't claim a new job if all threads are already occupied, preventing unbounded job accumulation in memory.

---

## Job dependency graphs

Jobs can declare dependencies at submission time:

```bash
# Job C only runs after job A and job B both succeed
curl -X POST /jobs -d '{
  "type": "generate_report",
  "payload": {"report_id": "Q4"},
  "depends_on": ["<job_id_a>", "<job_id_b>"]
}'
```

Dependencies are stored in a `job_dependencies` table and enforced directly in the claim query via a `NOT EXISTS` subquery — a job stays unclaimed until every upstream dependency reaches `status = succeeded`. No polling, no application-level checks.

```bash
# Inspect the full dependency tree with live statuses
GET /jobs/{id}/dependencies
```

---

## Distributed tracing: job timeline

The job timeline includes submissions, claims, starts, retries, watchdog requeues, and terminal outcomes. Worker events include the worker ID and attempt number. The API returns events in timestamp order with event ID as a tie-breaker.

```text
GET /jobs/{id}/timeline
```

The [bundled recorded run](static/recorded-run.json) shows a watchdog requeue followed by a different worker completing attempt 2 for the same job ID. The recording includes the result returned by the replacement worker.

---

## Dead letter queue

Jobs that exhaust all retry attempts are moved to `dead_jobs` with full attempt history:

```json
{
  "id": "dlq-uuid",
  "original_job_id": "job-uuid",
  "type": "flaky_task",
  "failure_reason": "max_attempts_exceeded",
  "attempt_history": [
    {"attempt": 1, "error": "connection timeout", "timestamp": "..."},
    {"attempt": 2, "error": "connection timeout", "timestamp": "..."},
    {"attempt": 3, "error": "upstream 500",        "timestamp": "..."}
  ],
  "died_at": "2026-06-10T14:32:00Z"
}
```

```bash
GET  /dead-jobs              # list all dead jobs with attempt history
POST /dead-jobs/{id}/replay  # re-enqueue with attempts reset to 0
```

---

## Rate limiting

Job submission is protected by a token bucket rate limiter, implemented as a thread-safe class with `threading.Lock()`:

```
RATE_LIMIT_CAPACITY = 100   # burst capacity (tokens)
RATE_LIMIT_RPS      = 20    # sustained refill rate (tokens/sec)
```

Tokens refill continuously based on elapsed time — not in discrete windows — so burst allowance is always accurate. Exceeding the limit returns:

```json
HTTP 429
{ "error": "rate limit exceeded", "retry_after_ms": 48 }
```

---

## Benchmark results

The runner starts a local API and uses 1, 2, and 4 scheduler processes in successive runs. Each run submits 48 `send_email` jobs (a simulated 500 ms handler) with 12 client threads, two threads per worker, and 200 ms status polling.

```bash
bash scripts/with-local-postgres.sh python benchmark/run.py \
  --workers 1 2 4 --worker-threads 2 --clients 12 --jobs 48 --type send_email
```

| Worker processes | Successful jobs/sec | p95 latency | Completed |
| ---: | ---: | ---: | ---: |
| 1 | 3.61 | 3.60s | 48/48 |
| 2 | 6.50 | 2.55s | 48/48 |
| 4 | 7.78 | 2.17s | 48/48 |

Throughput counts successful completions per second across the full run. Latencies run from submission to observed completion and include queue and polling time. The [raw results](static/benchmark-results.json) report the environment, p50/p95/p99, all outcome counts, and successful job latencies.

### Dependency ordering benchmark

With the local Compose stack running, submit a graph of simulated jobs and check whether workers claim each child after every parent succeeds.

```bash
DATABASE_URL="postgresql://postgres:password@127.0.0.1:${KRONOS_POSTGRES_PORT:-5433}/job_scheduler" \
  python benchmark/dag_benchmark.py --shape diamond --jobs 10 --timeout 30
```

The runner also supports `linear`, `tree`, and seeded `random` graphs. It reports the active worker count, elapsed time, job outcomes, dependency violations, and repeated starts. A timeout, failed job, or failed ordering check produces a nonzero exit code.

---

## API reference

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/jobs` | Submit a job. Body: `{type, payload, priority, depends_on?}` |
| `POST` | `/demo/jobs` | Submit a sales report over fixed sample data with a UUID `request_id` for safe retries |
| `POST` | `/demo/workflows` | Submit linked validation and report jobs with a UUID `request_id` |
| `POST` | `/internal/triage/jobs` | Queue a StaySync triage job. Requires the service token. |
| `GET` | `/internal/triage/jobs/{id}` | Read a triage job using the service token, PG ID, and complaint ID |
| `GET` | `/health` | Check API and database readiness |
| `GET` | `/jobs/{id}` | Status, attempts, timestamps, error, and any saved result |
| `GET` | `/jobs/{id}/timeline` | Full event log across all workers |
| `GET` | `/jobs/{id}/dependencies` | Dependency tree with live statuses |
| `GET` | `/jobs` | List jobs. Filter: `?status=pending\|failed\|...` |
| `GET` | `/metrics` | Live counts by status, active workers, jobs/sec |
| `GET` | `/dead-jobs` | All jobs in the dead letter queue |
| `POST` | `/dead-jobs/{id}/replay` | Re-enqueue a dead job from scratch |

---

## Job types

| Type | Behavior | Purpose |
|------|----------|---------|
| `send_email` | sleep 0.5s | Simulates external API call latency |
| `resize_image` | sleep 1–2s random | Simulates CPU-bound work |
| `generate_report` | sleep 2–3s | Simulates long-running task |
| `flaky_task` | fails 40% of the time | Exercises retry logic and DLQ |
| `validate_sales_csv` | Reads order CSV rows and records accepted rows and validation errors | First job in the sales workflow |
| `csv_sales_report` | Totals accepted orders and revenue by region | Runs after validation succeeds |

The email, image, and flaky-task handlers simulate work for benchmark and reliability tests. The CSV workflow validates and summarizes actual file contents.

---

## Running locally

**Requirements:** Docker, Docker Compose

```bash
git clone https://github.com/adamyatiwari12/Kronos.git
cd Kronos
docker compose up --build
```

Open the dashboard at `http://localhost:8000/static/`. To apply schema changes to an existing Compose database, run `docker compose run --rm api python init_db.py` before starting the upgraded workers and API.

Compose publishes PostgreSQL on `127.0.0.1:5433` by default. Set `KRONOS_POSTGRES_PORT` to choose another host port. Services inside Compose connect to `postgres:5432`.

For host-side tests and benchmarks, install `requirements.txt` into a Python virtual environment and place PostgreSQL's local server tools on your path. Run the commands above with that environment active.

**Environment variables:**

| Variable | Default | Description |
|----------|---------|-------------|
| `DATABASE_URL` | (required) | PostgreSQL connection string |
| `WORKER_THREADS` | `4` | Threads per worker process |
| `HEARTBEAT_INTERVAL_SECONDS` | `5` | Seconds between worker heartbeats |
| `HEARTBEAT_TIMEOUT_SECONDS` | `15` | Heartbeat age eligible for recovery |
| `WATCHDOG_POLL_SECONDS` | `10` | Seconds between watchdog checks |
| `DEMO_ALLOWED_ORIGINS` | empty | Comma-separated browser origins for the static demo |
| `RATE_LIMIT_RPS` | `20` | Sustained job submission rate |
| `RATE_LIMIT_CAPACITY` | `100` | Burst token capacity |

---

## Deployment

### Static demo

1. In the GitHub repository's Pages settings, select **GitHub Actions** as the source.
2. Set the Render service environment variable `DEMO_ALLOWED_ORIGINS` to `https://adamyatiwari12.github.io` and deploy the API changes.
3. Set the repository Actions variable `KRONOS_API_URL` if your API origin differs from the existing Render URL.
4. Run the **Deploy Kronos demo** workflow and use its Pages URL on your résumé.

The static page loads the recorded timeline and benchmark from GitHub Pages. It contacts the API only when a visitor runs a job or enables live metrics.

Kronos is deployed as a single Docker container on Render's free tier, with a separate managed PostgreSQL instance.

### How it works

Render charges for separate Background Worker instances, which would make the standard 3-service architecture (API + Worker + Watchdog) paid. Instead, all three processes run inside one free Web Service container using a `start.sh` entrypoint:

```bash
#!/bin/bash
# start.sh

# Step 1: initialize DB tables (idempotent — safe to run on every boot)
python init_db.py

# Step 2: start worker and watchdog in the background
python worker/worker.py &
python worker/watchdog.py &

# Step 3: start the API in the foreground
# uvicorn keeping the foreground alive keeps the container alive
exec uvicorn api.main:app --host 0.0.0.0 --port $PORT
```

The `Dockerfile` sets this as the default entrypoint:
```dockerfile
CMD ["bash", "start.sh"]
```

### Render setup

| Resource | Type | Plan |
|----------|------|------|
| `kronos-db` | PostgreSQL | Free |
| `kronos-api` | Web Service (Docker) | Free |

**Steps:**
1. Create a **PostgreSQL** database on Render → copy the **Internal Connection URL**
2. Create a **Web Service** → select **Docker** environment → connect your GitHub repo
3. Add environment variable: `DATABASE_URL = <internal connection URL>`
4. Deploy — Render builds the image, boots the container, and your API is live

**On every deploy:** `init_db.py` runs first and creates tables with `CREATE TABLE IF NOT EXISTS` — safe to run repeatedly with no side effects.

### Live URLs

- **API:** `https://your-api.onrender.com`
- **Metrics:** `https://your-api.onrender.com/metrics`

If the API has gone idle, the first live request can wait for a cold start. The demo shows connection and retry status during that wait.

---

## Project structure

```
kronos/
├── api/
│   └── main.py              # FastAPI app — all endpoints
├── worker/
│   ├── worker.py            # Claim loop, thread pool, job execution
│   └── watchdog.py          # Dead worker detection and job recovery
├── db/
│   ├── schema.sql           # All table definitions
│   └── connection.py        # Connection pool + log_event() helper
├── benchmark/
│   └── run.py               # Throughput + latency benchmark
├── init_db.py               # Idempotent table creation — runs on every boot
├── start.sh                 # Entrypoint: init → worker & watchdog → API
├── Dockerfile               # Single container for all three processes
└── docker-compose.yml       # Local dev: PostgreSQL + API + Worker + Watchdog
```

---

## Database schema

```
jobs                        job_events
────────────────────────    ────────────────────────
id            uuid PK       id            uuid PK
type          text          job_id        FK → jobs
payload       jsonb         event_type    text
priority      int           worker_id     text
status        text          metadata      jsonb
worker_id     text          created_at    timestamptz
attempts      int
max_attempts  int           job_dependencies
created_at    timestamptz   ────────────────────────
claimed_at    timestamptz   job_id        FK → jobs
finished_at   timestamptz   depends_on_job_id  FK → jobs
error         text
                            dead_jobs
worker_heartbeats           ────────────────────────
────────────────────────    id            uuid PK
worker_id     text PK       original_job_id  uuid
last_seen     timestamptz   type          text
status        text          payload       jsonb
active_threads int          failure_reason text
jobs_completed int          last_error    text
                            attempt_history jsonb
                            died_at       timestamptz
```

`status` is the state machine: `pending → claimed → running → succeeded / failed / retrying`. Worker state changes and their events commit in the same transaction.

---

## Design decisions

**Why PostgreSQL and not Redis?**
PostgreSQL handles durable job state, dependency checks, and concurrent claiming in the same database. The jobs table and event history can be updated in a single transaction.

**Why `SKIP LOCKED` over application-level locking?**
Application mutexes don't work across processes or machines. DB-level row locking does. `SKIP LOCKED` specifically avoids the thundering herd problem — workers don't queue up behind a locked row, they move on immediately. This is what makes horizontal scaling work cleanly.

**Why per-thread DB connections?**
Sharing a single connection across threads in psycopg2 requires explicit locking and serializes all DB operations. Per-thread connections let threads claim and execute jobs truly concurrently — no hidden serialization.

**Why a separate watchdog process?**
If the watchdog ran inside a worker, it would die with the worker. A separate process provides independent failure domains — the watchdog survives worker crashes and can recover their jobs. This is the same principle behind Kubernetes controllers and supervisord.

**Why bundle API + Worker + Watchdog into one container?**
Render's free tier supports one Web Service but charges for Background Workers. Running all three processes inside a single container via `start.sh` keeps the entire system free to deploy. The tradeoff is that a container crash takes down all three processes simultaneously — acceptable for a portfolio project, but in production you'd want independent failure domains with separate services. The logical architecture (three distinct processes with separate responsibilities) remains correct; only the deployment topology is consolidated.

**Why record job events instead of just updating job status?**
A single `status` column tells you where a job is now. The `job_events` table tells you everywhere it's been and why. This is the difference between a counter and a log — and logs are what you need when debugging a job that got retried three times across two workers before being recovered by the watchdog.

---

## Tech stack

- **Python 3.11** — workers, watchdog, benchmark runner
- **FastAPI + uvicorn** — async REST API
- **PostgreSQL** — job store, row-level locking, heartbeats (hosted on Render)
- **psycopg2** — DB driver with connection pooling
- **Docker** — single container running API + Worker + Watchdog via `start.sh`
- **Docker Compose** — local dev orchestration
- **Render** — Web Service (Docker) + managed PostgreSQL
