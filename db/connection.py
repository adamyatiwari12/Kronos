import os
from psycopg2 import pool
from contextlib import contextmanager
from dotenv import load_dotenv
from psycopg2.extras import Json

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")

if DATABASE_URL:
    db_pool = pool.ThreadedConnectionPool(
        minconn=1,
        maxconn=20,
        dsn=DATABASE_URL
    )
else:
    DB_HOST = os.getenv("DB_HOST", "localhost")
    DB_NAME = os.getenv("DB_NAME", "postgres")
    DB_USER = os.getenv("DB_USER", "postgres")
    DB_PASS = os.getenv("DB_PASSWORD", "postgres")
    DB_PORT = os.getenv("DB_PORT", "5432")

    db_pool = pool.ThreadedConnectionPool(
        minconn=1,
        maxconn=20,
        host=DB_HOST,
        database=DB_NAME,
        user=DB_USER,
        password=DB_PASS,
        port=DB_PORT,
    )

@contextmanager
def get_db_connection():
    """Yields a database connection from the pool."""
    conn = db_pool.getconn()
    try:
        yield conn
    finally:
        db_pool.putconn(conn)

def log_event(conn, job_id, event_type, worker_id=None, metadata=None):
    """Log an event for a job."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO job_events (job_id, event_type, worker_id, metadata)
            VALUES (%s, %s, %s, %s);
            """,
            (job_id, event_type, worker_id, Json(metadata) if metadata else None)
        )



def record_failed_job(conn, job_id, worker_id, attempt, reason, error):
    """Record a terminal failure after its caller updates and locks the job row."""
    log_event(conn, job_id, "failed", worker_id, {"attempt": attempt, "error": error})
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO dead_jobs (original_job_id, type, payload, failure_reason, last_error, attempt_history)
            SELECT j.id, j.type, j.payload, %s, %s,
                (SELECT jsonb_agg(jsonb_build_object(
                    'attempt_num', (e.metadata->>'attempt')::int,
                    'error', e.metadata->>'error',
                    'timestamp', e.created_at
                ) ORDER BY e.created_at, e.id)
                 FROM job_events e WHERE e.job_id = j.id AND e.event_type IN ('retried', 'failed'))
            FROM jobs j WHERE j.id = %s
            """,
            (reason, error, job_id),
        )
