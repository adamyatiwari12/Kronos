import os
import sys
import time

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from db.connection import get_db_connection, log_event, record_failed_job

HEARTBEAT_TIMEOUT_SECONDS = int(os.environ.get('HEARTBEAT_TIMEOUT_SECONDS', '15'))
WATCHDOG_POLL_SECONDS = float(os.environ.get('WATCHDOG_POLL_SECONDS', '10'))
RETENTION_DAYS_SUCCESS = int(os.environ.get("RETENTION_DAYS_SUCCESS", "7"))
RETENTION_DAYS_DEAD = int(os.environ.get("RETENTION_DAYS_DEAD", "30"))



def check_dead_workers(conn):
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            UPDATE worker_heartbeats SET status = 'dead'
            WHERE last_seen < NOW() - %s * INTERVAL '1 second' AND status = 'active'
            RETURNING worker_id
            """,
            (HEARTBEAT_TIMEOUT_SECONDS,),
        )
        for (worker_id,) in cur.fetchall():
            cur.execute(
                """
                UPDATE jobs
                SET status = 'pending', worker_id = NULL, claimed_at = NULL
                WHERE worker_id = %s AND status IN ('claimed', 'running', 'retrying')
                AND attempts < max_attempts
                RETURNING id, attempts
                """,
                (worker_id,),
            )
            for job_id, attempts in cur.fetchall():
                log_event(conn, job_id, "requeued_by_watchdog", worker_id, {
                    "old_worker_id": worker_id, "attempt": attempts
                })

            cur.execute(
                """
                UPDATE jobs SET status = 'failed', finished_at = NOW(), error = %s
                WHERE worker_id = %s AND status IN ('claimed', 'running', 'retrying')
                AND attempts >= max_attempts
                RETURNING id, attempts
                """,
                ("Worker heartbeat expired", worker_id),
            )
            for job_id, attempts in cur.fetchall():
                record_failed_job(conn, job_id, worker_id, attempts, "Worker lost on final attempt", "Worker heartbeat expired")

        # Older watchdog versions left exhausted jobs pending after recovery.
        cur.execute(
            """
            UPDATE jobs SET status = 'failed', finished_at = NOW(), error = %s
            WHERE status = 'pending' AND attempts >= max_attempts
            RETURNING id, attempts
            """,
            ("Attempt budget exhausted",),
        )
        for job_id, attempts in cur.fetchall():
            record_failed_job(conn, job_id, None, attempts, "Max attempts reached", "Attempt budget exhausted")


def cleanup_old_data(conn):
    with conn.cursor() as cur:
        # Delete old successful jobs
        cur.execute(
            """
            DELETE FROM jobs 
            WHERE status = 'succeeded' 
            AND finished_at < NOW() - INTERVAL '%s days';
            """,
            (RETENTION_DAYS_SUCCESS,)
        )
        succeeded_deleted = cur.rowcount
        
        # Delete old dead jobs
        cur.execute(
            """
            DELETE FROM dead_jobs 
            WHERE died_at < NOW() - INTERVAL '%s days';
            """,
            (RETENTION_DAYS_DEAD,)
        )
        dead_deleted = cur.rowcount
        
        if succeeded_deleted > 0 or dead_deleted > 0:
            print(f"Cleanup: Deleted {succeeded_deleted} old successful jobs and {dead_deleted} old dead jobs.")
            
        conn.commit()

def run_watchdog():
    print("Starting watchdog...")
    last_cleanup = 0
    with get_db_connection() as conn:
        while True:
            try:
                check_dead_workers(conn)
                
                # Run database cleanup once every hour (3600 seconds)
                now = time.time()
                if now - last_cleanup > 3600:
                    cleanup_old_data(conn)
                    last_cleanup = now
                    
            except Exception as e:
                print(f"Watchdog error: {e}")
                conn.rollback()
            time.sleep(WATCHDOG_POLL_SECONDS)

if __name__ == "__main__":
    run_watchdog()
