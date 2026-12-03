from fastapi import FastAPI, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, Dict, Any
import psycopg2
from psycopg2.extras import RealDictCursor
import sys
import os
import json
import time
import threading
from uuid import UUID, NAMESPACE_URL, uuid5
from fastapi.responses import JSONResponse

# Add the parent directory to sys.path to be able to import db
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from db.connection import get_db_connection, log_event
from api.triage import router as triage_router
from sales_report import (
    CSV_REPORT_TYPE, SALES_REPORT_TYPE, SAMPLE_CSV_PATH, SAMPLE_ORDERS_PATH, VALIDATE_CSV_TYPE,
)
from staysync_triage import TRIAGE_JOB_TYPE

app = FastAPI(title="Job Scheduler API")
app.include_router(triage_router)

demo_origins = [
    origin.strip() for origin in os.getenv("DEMO_ALLOWED_ORIGINS", "").split(",") if origin.strip()
]
if demo_origins:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=demo_origins,
        allow_methods=["GET", "POST"],
        allow_headers=["Content-Type"],
    )


class TokenBucket:
    def __init__(self, capacity: int, refill_rate: float):
        self.capacity = capacity
        self.tokens = capacity
        self.refill_rate = refill_rate
        self.last_refill = time.time()
        self.lock = threading.Lock()

    def consume(self, n: int = 1):
        with self.lock:
            now = time.time()
            elapsed = now - self.last_refill
            
            # Refill tokens
            tokens_to_add = elapsed * self.refill_rate
            self.tokens = min(self.capacity, self.tokens + tokens_to_add)
            self.last_refill = now
            
            if self.tokens >= n:
                self.tokens -= n
                return True, 0
            else:
                # Calculate time until enough tokens
                tokens_needed = n - self.tokens
                wait_time_sec = tokens_needed / self.refill_rate
                return False, int(wait_time_sec * 1000)

RATE_LIMIT_CAPACITY = int(os.environ.get("RATE_LIMIT_CAPACITY", "100"))
RATE_LIMIT_RPS = float(os.environ.get("RATE_LIMIT_RPS", "20"))
job_rate_limiter = TokenBucket(capacity=RATE_LIMIT_CAPACITY, refill_rate=RATE_LIMIT_RPS)
demo_rate_limiter = TokenBucket(capacity=5, refill_rate=0.5)

# Mount static directory for the dashboard UI
import os as _os
if not _os.path.exists("static"):
    _os.makedirs("static")
app.mount("/static", StaticFiles(directory="static", html=True), name="static")

class JobSubmitRequest(BaseModel):
    type: str
    payload: Optional[Dict[str, Any]] = None
    priority: int = 5
    max_attempts: int = 3
    depends_on: Optional[list[int]] = None

@app.post("/jobs", status_code=201)
def submit_job(job_req: JobSubmitRequest):
    """Submit a new job."""
    if job_req.type == TRIAGE_JOB_TYPE:
        raise HTTPException(status_code=422, detail="This job type requires the StaySync integration")
    allowed, retry_after_ms = job_rate_limiter.consume(1)
    if not allowed:
        return JSONResponse(
            status_code=429,
            content={"error": "rate limit exceeded", "retry_after_ms": retry_after_ms}
        )
        
    with get_db_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                INSERT INTO jobs (type, payload, priority, max_attempts)
                VALUES (%s, %s, %s, %s)
                RETURNING id, type, priority, status, created_at;
                """,
                (job_req.type, psycopg2.extras.Json(job_req.payload) if job_req.payload else None, job_req.priority, job_req.max_attempts)
            )
            new_job = cur.fetchone()
            
            if job_req.depends_on:
                for dep_id in job_req.depends_on:
                    cur.execute(
                        """
                        INSERT INTO job_dependencies (job_id, depends_on_job_id)
                        SELECT %s, id FROM jobs WHERE id = %s AND type <> %s
                        """,
                        (new_job['id'], dep_id, TRIAGE_JOB_TYPE),
                    )
                    if not cur.rowcount:
                        raise HTTPException(status_code=422, detail="Dependency job not found")
            
            log_event(conn, new_job['id'], 'submitted')
            conn.commit()
    return new_job

class DemoJobRequest(BaseModel):
    request_id: UUID


@app.get("/health")
def health():
    with get_db_connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT 1")
    return {"status": "ok"}


@app.post("/demo/jobs", status_code=201)
def submit_demo_job(request: DemoJobRequest):
    """Queue a fixed demonstration job once per client-generated request ID."""
    request_id = str(request.request_id)
    with get_db_connection() as conn, conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        lookup = "SELECT id, type, status, created_at FROM jobs WHERE demo_request_id = %s"
        cur.execute(lookup, (request_id,))
        if job := cur.fetchone():
            return job
        allowed, retry_after_ms = demo_rate_limiter.consume()
        if not allowed:
            return JSONResponse(status_code=429, content={"retry_after_ms": retry_after_ms})
        orders = json.loads(SAMPLE_ORDERS_PATH.read_text(encoding="utf-8"))
        cur.execute(
            """
            INSERT INTO jobs (type, payload, priority, demo_request_id)
            VALUES (%s, %s, 5, %s)
            ON CONFLICT (demo_request_id) DO NOTHING
            RETURNING id, type, status, created_at
            """,
            (SALES_REPORT_TYPE, psycopg2.extras.Json({"orders": orders}), request_id),
        )
        if job := cur.fetchone():
            log_event(conn, job["id"], "submitted")
            return job
        cur.execute(lookup, (request_id,))
        return cur.fetchone()


@app.post("/demo/workflows", status_code=201)
def submit_sales_workflow(request: DemoJobRequest):
    """Create the report and its validation prerequisite in one transaction."""
    request_id = str(uuid5(NAMESPACE_URL, f"kronos:sales-workflow:{request.request_id}"))
    lookup = """
        SELECT report.id AS report_id, d.depends_on_job_id AS validation_id
        FROM jobs report JOIN job_dependencies d ON d.job_id = report.id
        WHERE report.demo_request_id = %s
    """
    with get_db_connection() as conn, conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(lookup, (request_id,))
        if workflow := cur.fetchone():
            return workflow
        allowed, retry_after_ms = demo_rate_limiter.consume()
        if not allowed:
            return JSONResponse(status_code=429, content={"retry_after_ms": retry_after_ms})
        cur.execute(
            """
            INSERT INTO jobs (type, demo_request_id) VALUES (%s, %s)
            ON CONFLICT (demo_request_id) DO NOTHING RETURNING id
            """,
            (CSV_REPORT_TYPE, request_id),
        )
        report = cur.fetchone()
        if report is None:
            cur.execute(lookup, (request_id,))
            return cur.fetchone()

        cur.execute(
            "INSERT INTO jobs (type, payload) VALUES (%s, %s) RETURNING id",
            (VALIDATE_CSV_TYPE, psycopg2.extras.Json({"csv": SAMPLE_CSV_PATH.read_text(encoding="utf-8")})),
        )
        validation_id = cur.fetchone()["id"]
        report_id = report["id"]
        cur.execute(
            "INSERT INTO job_dependencies (job_id, depends_on_job_id) VALUES (%s, %s)",
            (report_id, validation_id),
        )
        log_event(conn, validation_id, "submitted")
        log_event(conn, report_id, "submitted")
        return {"report_id": report_id, "validation_id": validation_id}


@app.get("/jobs/{job_id}")
def get_job_status(job_id: int):
    """Get the status of a specific job."""
    with get_db_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT id, type, payload, priority, status, worker_id, attempts, created_at, claimed_at, finished_at, error,
                    result
                FROM jobs
                WHERE id = %s AND type <> %s;
                """,
                (job_id, TRIAGE_JOB_TYPE)
            )
            job = cur.fetchone()
            
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
        
    return job

@app.get("/jobs/{job_id}/timeline")
def get_job_timeline(job_id: int):
    """Get the timeline of events for a specific job."""
    with get_db_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT e.event_type, e.worker_id, e.metadata, e.created_at as timestamp
                FROM job_events e JOIN jobs j ON j.id = e.job_id
                WHERE e.job_id = %s AND j.type <> %s
                ORDER BY e.created_at ASC, e.id ASC;
                """,
                (job_id, TRIAGE_JOB_TYPE)
            )
            events = cur.fetchall()
            
    return events

@app.get("/jobs/{job_id}/dependencies")
def get_job_dependencies(job_id: int):
    """Get the dependency tree with statuses for a specific job."""
    with get_db_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT d.depends_on_job_id as id, j.type, j.status, j.created_at
                FROM job_dependencies d
                JOIN jobs j ON d.depends_on_job_id = j.id
                JOIN jobs child ON child.id = d.job_id
                WHERE d.job_id = %s AND child.type <> %s AND j.type <> %s;
                """,
                (job_id, TRIAGE_JOB_TYPE, TRIAGE_JOB_TYPE)
            )
            dependencies = cur.fetchall()
            
    return dependencies

@app.get("/jobs")
def list_jobs(status: Optional[str] = None):
    """List jobs with optional filter by status."""
    with get_db_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            if status:
                cur.execute(
                    "SELECT id, type, priority, status, created_at FROM jobs WHERE status = %s AND type <> %s ORDER BY created_at DESC LIMIT 100;",
                    (status, TRIAGE_JOB_TYPE),
                )
            else:
                cur.execute(
                    "SELECT id, type, priority, status, created_at FROM jobs WHERE type <> %s ORDER BY created_at DESC LIMIT 100;",
                    (TRIAGE_JOB_TYPE,),
                )
            jobs = cur.fetchall()
    return jobs

@app.get("/dead-jobs")
def list_dead_jobs():
    """List all dead jobs."""
    with get_db_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM dead_jobs WHERE type <> %s ORDER BY died_at DESC LIMIT 100;", (TRIAGE_JOB_TYPE,))
            jobs = cur.fetchall()
    return jobs

@app.post("/dead-jobs/{dead_job_id}/replay", status_code=201)
def replay_dead_job(dead_job_id: int):
    """Replay a dead job by inserting it back into the jobs table."""
    with get_db_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            # 1. Fetch the dead job
            cur.execute(
                "SELECT original_job_id, type, payload FROM dead_jobs WHERE id = %s AND type <> %s;",
                (dead_job_id, TRIAGE_JOB_TYPE),
            )
            dead_job = cur.fetchone()
            
            if not dead_job:
                raise HTTPException(status_code=404, detail="Dead job not found")
                
            # 2. Insert into jobs table
            cur.execute(
                """
                INSERT INTO jobs (type, payload, priority, max_attempts)
                VALUES (%s, %s, %s, %s)
                RETURNING id, type, priority, status, created_at;
                """,
                (dead_job['type'], psycopg2.extras.Json(dead_job['payload']) if dead_job['payload'] else None, 5, 3)
            )
            new_job = cur.fetchone()
            
            # 3. Log event
            log_event(conn, new_job['id'], 'submitted')
            
            # 4. Delete from dead_jobs
            cur.execute("DELETE FROM dead_jobs WHERE id = %s;", (dead_job_id,))
            
            conn.commit()
            
    return new_job

@app.get("/benchmark/results")
def get_benchmark_results():
    """Return the latest benchmark results."""
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    for results_path in (root / "static" / "benchmark-results.json", root / "benchmark" / "results.json"):
        if results_path.is_file():
            with results_path.open() as results:
                return json.load(results)
    raise HTTPException(status_code=404, detail="Benchmark results not found")


@app.get("/metrics")
def get_metrics():
    """Return counts grouped by status, avg latency, and worker count."""
    with get_db_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            # Counts grouped by status
            cur.execute("SELECT status, count(*) FROM jobs WHERE type <> %s GROUP BY status;", (TRIAGE_JOB_TYPE,))
            status_counts = {row['status']: row['count'] for row in cur.fetchall()}
            
            # Avg latency of last 100 jobs (only considering succeeded ones for valid latency)
            cur.execute(
                """
                SELECT avg(EXTRACT(EPOCH FROM (finished_at - created_at))) as avg_latency
                FROM (
                    SELECT created_at, finished_at
                    FROM jobs
                    WHERE status = 'succeeded' AND finished_at IS NOT NULL AND type <> %s
                    ORDER BY finished_at DESC
                    LIMIT 100
                ) as last_jobs;
                """,
                (TRIAGE_JOB_TYPE,),
            )
            latency_row = cur.fetchone()
            avg_latency = float(latency_row['avg_latency']) if latency_row and latency_row['avg_latency'] else 0.0
            
            # Worker count
            cur.execute("SELECT count(*) FROM worker_heartbeats WHERE status = 'active' AND last_seen >= NOW() - INTERVAL '30 seconds';")
            worker_count = cur.fetchone()['count']
            
    return {
        "status_counts": status_counts,
        "avg_latency_seconds": avg_latency,
        "active_workers": worker_count
    }
