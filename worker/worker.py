import os
import sys
import time
import uuid
import psycopg2
import random
import threading
import signal
import concurrent.futures
from psycopg2.extras import Json, RealDictCursor

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from db.connection import get_db_connection, log_event, record_failed_job
from sales_report import CSV_REPORT_TYPE, SALES_REPORT_TYPE, VALIDATE_CSV_TYPE, build_sales_report, validate_sales_csv
from staysync_triage import TRIAGE_JOB_TYPE, PermanentTriageError, deliver_triage

WORKER_ID = f"worker-{uuid.uuid4().hex[:8]}"
WORKER_THREADS = int(os.environ.get("WORKER_THREADS", "4"))
HEARTBEAT_INTERVAL_SECONDS = float(os.environ.get("HEARTBEAT_INTERVAL_SECONDS", "5"))

shutdown_event = threading.Event()
job_semaphore = threading.Semaphore(WORKER_THREADS)
active_threads_count = 0
active_threads_lock = threading.Lock()

def signal_handler(signum, frame):
    print(f"\n[{WORKER_ID}] Received shutdown signal. Finishing current job and exiting...")
    shutdown_event.set()

def heartbeat_thread_func():
    """Refresh this worker’s heartbeat until shutdown."""
    while not shutdown_event.is_set():
        with active_threads_lock:
            current_active = active_threads_count
            
        try:
            with get_db_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO worker_heartbeats (worker_id, last_seen, status, jobs_completed, active_threads)
                        VALUES (%s, NOW(), 'active', 0, %s)
                        ON CONFLICT (worker_id) 
                        DO UPDATE SET last_seen = NOW(), status = 'active', active_threads = %s;
                        """,
                        (WORKER_ID, current_active, current_active)
                    )
                    conn.commit()
        except Exception as e:
            print(f"Heartbeat error: {e}")
        
        shutdown_event.wait(HEARTBEAT_INTERVAL_SECONDS)

def claim_job(conn):
    """Claim the highest priority pending job."""
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        # Serialize claiming with the watchdog marking this worker dead.
        cur.execute(
            "SELECT 1 FROM worker_heartbeats WHERE worker_id = %s AND status = 'active' FOR SHARE",
            (WORKER_ID,),
        )
        if cur.fetchone() is None:
            conn.commit()
            return None

        cur.execute(
            """
            SELECT * FROM jobs
            WHERE status = 'pending'
            AND attempts < max_attempts
            AND NOT EXISTS (
                SELECT 1 FROM job_dependencies d
                JOIN jobs dep ON d.depends_on_job_id = dep.id
                WHERE d.job_id = jobs.id AND dep.status != 'succeeded'
            )
            ORDER BY priority DESC, created_at ASC, id ASC
            FOR UPDATE SKIP LOCKED
            LIMIT 1;
            """
        )
        job = cur.fetchone()
        
        if job:
            cur.execute(
                """
                UPDATE jobs
                SET status = 'claimed', worker_id = %s, claimed_at = NOW()
                WHERE id = %s RETURNING claimed_at;
                """,
                (WORKER_ID, job['id'])
            )
            job["claimed_at"] = cur.fetchone()["claimed_at"]
            log_event(conn, job["id"], "claimed", worker_id=WORKER_ID, metadata={"attempt": job["attempts"] + 1})
        conn.commit()
            
    return job

def get_validated_orders(report_id):
    with get_db_connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT parent.result FROM job_dependencies d
            JOIN jobs parent ON parent.id = d.depends_on_job_id
            WHERE d.job_id = %s AND parent.type = %s AND parent.status = 'succeeded'
            """,
            (report_id, VALIDATE_CSV_TYPE),
        )
        row = cur.fetchone()
    if row is None or row[0] is None:
        raise ValueError("The sales report requires a completed CSV validation job.")
    return row[0]["orders"]


def run_handler(job):
    job_type = job["type"]
    print(f"[{WORKER_ID}] Executing job {job['id']} of type {job_type}")
    if job_type == TRIAGE_JOB_TYPE:
        return deliver_triage(job["payload"])
    if job_type == VALIDATE_CSV_TYPE:
        time.sleep(0.8)
        return validate_sales_csv(job["payload"]["csv"])
    if job_type in (SALES_REPORT_TYPE, CSV_REPORT_TYPE):
        # Give viewers time to see the running state before the report appears.
        time.sleep(1.5)
        orders = get_validated_orders(job["id"]) if job_type == CSV_REPORT_TYPE else job["payload"]["orders"]
        return build_sales_report(orders)

    if job_type == "send_email":
        time.sleep(0.5)
        print(f"[{WORKER_ID}] Payload: {job.get('payload')}")
    elif job_type == "resize_image":
        time.sleep(random.uniform(1.0, 2.0))
    elif job_type == "generate_report":
        time.sleep(random.uniform(2.0, 3.0))
    elif job_type == "flaky_task":
        if random.random() < 0.4:
            raise RuntimeError("Random failure in flaky_task")
        time.sleep(0.5)
    else:
        time.sleep(1)


def execute_job(job):
    """Persist each transition and its event together, while this claim owns the job."""
    job_id = job["id"]
    attempt = job["attempts"] + 1
    claim = (job_id, WORKER_ID, job["claimed_at"])

    with get_db_connection() as conn, conn, conn.cursor() as cur:
        cur.execute(
            """
            UPDATE jobs SET status = 'running', attempts = %s
            WHERE id = %s AND worker_id = %s AND claimed_at = %s AND status = 'claimed'
            """,
            (attempt, *claim),
        )
        if not cur.rowcount:
            return
        log_event(conn, job_id, "started", WORKER_ID, {"attempt": attempt})

    try:
        result = run_handler(job)
    except Exception as error:
        handle_job_failure(job, claim, attempt, str(error), retryable=not isinstance(error, PermanentTriageError))
        return

    with get_db_connection() as conn, conn, conn.cursor() as cur:
        cur.execute(
            """
            UPDATE jobs SET status = 'succeeded', finished_at = NOW(), error = NULL, result = %s
            WHERE id = %s AND worker_id = %s AND claimed_at = %s AND status = 'running'
            """,
            (Json(result) if result is not None else None, *claim),
        )
        if not cur.rowcount:
            return
        log_event(conn, job_id, "succeeded", WORKER_ID, {"attempt": attempt})

    # The counter is separate from the job transition to avoid locking the worker
    # heartbeat after the job row, the inverse of the watchdog's lock order.
    with get_db_connection() as conn, conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE worker_heartbeats SET jobs_completed = jobs_completed + 1 WHERE worker_id = %s",
            (WORKER_ID,),
        )


def handle_job_failure(job, claim, attempt, error, *, retryable=True):
    job_id = job["id"]
    should_retry = retryable and attempt < job["max_attempts"]
    backoff = 2 ** min(attempt, 10)
    with get_db_connection() as conn, conn, conn.cursor() as cur:
        cur.execute(
            """
            UPDATE jobs
            SET status = %s, error = %s, finished_at = CASE WHEN %s THEN NULL ELSE NOW() END
            WHERE id = %s AND worker_id = %s AND claimed_at = %s AND status = 'running'
            """,
            ("retrying" if should_retry else "failed", error, should_retry, *claim),
        )
        if not cur.rowcount:
            return

        if not should_retry:
            reason = "Max attempts reached" if retryable else "Permanent delivery failure"
            record_failed_job(conn, job_id, WORKER_ID, attempt, reason, error)
            return
        log_event(conn, job_id, "retried", WORKER_ID, {"attempt": attempt, "error": error, "retry_in_seconds": backoff})

    time.sleep(backoff)
    with get_db_connection() as conn, conn, conn.cursor() as cur:
        cur.execute(
            """
            UPDATE jobs SET status = 'pending', worker_id = NULL, claimed_at = NULL
            WHERE id = %s AND worker_id = %s AND claimed_at = %s AND status = 'retrying'
            """,
            claim,
        )
        if cur.rowcount:
            log_event(conn, job_id, "retry_ready", WORKER_ID, {"attempt": attempt})



def on_job_done(future):
    global active_threads_count
    if error := future.exception():
        print(f"[{WORKER_ID}] Job transition error: {error}")
    with active_threads_lock:
        active_threads_count -= 1
    job_semaphore.release()

def set_worker_dead():
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE worker_heartbeats SET status = 'dead' WHERE worker_id = %s", (WORKER_ID,))
                conn.commit()
    except Exception as e:
        print(f"Error setting worker dead: {e}")

def main_loop():
    print(f"Starting worker {WORKER_ID} with {WORKER_THREADS} threads")
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    hb_thread = threading.Thread(target=heartbeat_thread_func, daemon=True)
    hb_thread.start()
    
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=WORKER_THREADS)
    
    with get_db_connection() as conn:
        while not shutdown_event.is_set():
            # Wait for a free slot in the thread pool before claiming a job
            if not job_semaphore.acquire(timeout=1.0):
                continue
                
            try:
                job = claim_job(conn)
                
                if job:
                    global active_threads_count
                    with active_threads_lock:
                        active_threads_count += 1
                        
                    try:
                        future = executor.submit(execute_job, job)
                        future.add_done_callback(on_job_done)
                    except Exception as e:
                        with active_threads_lock:
                            active_threads_count -= 1
                        job_semaphore.release()
                        print(f"Executor submit failed: {e}")
                else:
                    job_semaphore.release()
                    time.sleep(1)
            except psycopg2.Error as e:
                print(f"Database error in main_loop: {e}")
                job_semaphore.release()
                time.sleep(5)
                conn.rollback()
                
    print(f"[{WORKER_ID}] Exiting cleanly. Waiting for remaining jobs to finish...")
    executor.shutdown(wait=True)
    set_worker_dead()

if __name__ == "__main__":
    main_loop()
