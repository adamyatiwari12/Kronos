"""Integration tests. Point KRONOS_TEST_DATABASE_URL at a fresh disposable database."""

import json
import os
import socket
from pathlib import Path
import subprocess
import sys
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
EXPECTED_REPORT = {
    "order_count": 12,
    "total_revenue_cents": 32389,
    "revenue_by_region_cents": {"Central": 12796, "East": 8896, "West": 10697},
}
EXPECTED_REJECTIONS = [
    {"line": 14, "reason": "Amount must be whole cents."},
    {"line": 15, "reason": "Sales region is missing."},
]


@unittest.skipUnless(os.environ.get("KRONOS_TEST_DATABASE_URL"), "Requires a disposable PostgreSQL database")
class SchedulerIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.update(
            DATABASE_URL=os.environ["KRONOS_TEST_DATABASE_URL"],
            WORKER_THREADS="2",
            HEARTBEAT_INTERVAL_SECONDS="0.2",
            HEARTBEAT_TIMEOUT_SECONDS="2",
            WATCHDOG_POLL_SECONDS="0.2",
        )
        subprocess.run([sys.executable, "init_db.py"], cwd=ROOT, check=True)

    def setUp(self):
        from api import main
        from db.connection import get_db_connection

        self.api = main
        self.get_db_connection = get_db_connection

    def launch(self, script):
        proc = subprocess.Popen([sys.executable, script], cwd=ROOT, stdout=subprocess.DEVNULL)
        self.addCleanup(self.stop, proc)
        return proc

    @staticmethod
    def stop(proc):
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=5)

    def submit(self, kind, *, max_attempts=3, priority=5, depends_on=None):
        return self.api.submit_job(self.api.JobSubmitRequest(
            type=kind, priority=priority, max_attempts=max_attempts, depends_on=depends_on,
        ))["id"]

    def wait_for(self, predicate, description, timeout=15):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if result := predicate():
                return result
            time.sleep(0.03)
        self.fail(f"Timed out waiting for {description}")

    def status(self, job_id, status):
        job = self.api.get_job_status(job_id)
        return job if job["status"] == status else None

    def test_crash_recovery_and_final_attempt(self):
        starter = self.launch("worker/worker.py")
        job_id = self.api.submit_demo_job(self.api.DemoJobRequest(request_id=uuid4()))["id"]
        exhausted = self.submit("generate_report", max_attempts=1)
        initial = self.wait_for(
            lambda: self.status(exhausted, "running") and self.status(job_id, "running"),
            "both jobs to be running",
        )
        self.assertEqual(self.api.get_job_status(exhausted)["worker_id"], initial["worker_id"])
        self.stop(starter)

        self.launch("worker/watchdog.py")
        self.launch("worker/worker.py")
        recovered = self.wait_for(lambda: self.status(job_id, "succeeded"), "replacement worker to finish")
        self.assertNotEqual(recovered["worker_id"], initial["worker_id"])
        self.assertEqual(recovered["attempts"], 2)
        self.assertEqual(recovered["result"], EXPECTED_REPORT)
        events = self.api.get_job_timeline(job_id)
        self.assertEqual([row["event_type"] for row in events], [
            "submitted", "claimed", "started", "requeued_by_watchdog", "claimed", "started", "succeeded",
        ])
        self.assertEqual(events[3]["worker_id"], initial["worker_id"])
        self.assertEqual(events[-1]["worker_id"], recovered["worker_id"])
        failed = self.api.get_job_status(exhausted)
        self.assertEqual((failed["status"], failed["attempts"]), ("failed", 1))
        dead = [job for job in self.api.list_dead_jobs() if job["original_job_id"] == exhausted]
        self.assertEqual(len(dead), 1)

    def test_diamond_dependencies_and_concurrent_claims(self):
        root = self.submit("generate_report")
        left = self.submit("send_email", priority=8, depends_on=[root])
        right = self.submit("send_email", priority=9, depends_on=[root])
        leaf = self.submit("send_email", priority=10, depends_on=[left, right])
        self.launch("worker/worker.py")
        self.launch("worker/worker.py")
        self.wait_for(lambda: self.status(leaf, "succeeded"), "diamond to finish")
        for parent_id, child_id in ((root, left), (root, right), (left, leaf), (right, leaf)):
            parent = self.api.get_job_status(parent_id)
            child = self.api.get_job_status(child_id)
            self.assertLessEqual(parent["finished_at"], child["claimed_at"])
        for job_id in (root, left, right, leaf):
            events = self.api.get_job_timeline(job_id)
            self.assertEqual([row["event_type"] for row in events], ["submitted", "claimed", "started", "succeeded"])

    def test_csv_workflow_recovers_after_report_worker_crash(self):
        workflow = self.api.submit_sales_workflow(self.api.DemoJobRequest(request_id=uuid4()))
        validation_id, report_id = workflow["validation_id"], workflow["report_id"]
        starter = self.launch("worker/worker.py")
        started = self.wait_for(lambda: self.status(report_id, "running"), "report job to start")
        self.stop(starter)
        validation = self.api.get_job_status(validation_id)
        self.assertEqual(validation["status"], "succeeded")
        self.assertLessEqual(validation["finished_at"], started["claimed_at"])
        self.assertEqual(validation["result"]["rejected"], EXPECTED_REJECTIONS)

        self.launch("worker/watchdog.py")
        self.launch("worker/worker.py")
        recovered = self.wait_for(lambda: self.status(report_id, "succeeded"), "replacement worker to save the report")
        self.assertNotEqual(recovered["worker_id"], started["worker_id"])
        self.assertEqual(recovered["attempts"], 2)
        self.assertEqual(recovered["result"], EXPECTED_REPORT)
        events = self.api.get_job_timeline(report_id)
        self.assertEqual([row["event_type"] for row in events], [
            "submitted", "claimed", "started", "requeued_by_watchdog", "claimed", "started", "succeeded",
        ])
        self.assertEqual(events[3]["worker_id"], started["worker_id"])
        self.assertEqual(events[-1]["worker_id"], recovered["worker_id"])

        if output := os.environ.get("KRONOS_RECORDING_PATH"):
            Path(output).write_text(json.dumps({
                "job_id": report_id, "type": recovered["type"], "events": events, "result": recovered["result"],
                "validation": {"job_id": validation_id, "rejected": validation["result"]["rejected"]},
                "capture": "Local CSV workflow crash-recovery integration test on PostgreSQL",
            }, default=lambda value: value.isoformat(), indent=2) + "\n")

    def test_displaced_worker_cannot_finish_a_new_claim(self):
        from worker import worker

        job_id = self.submit("send_email")
        with self.get_db_connection() as conn, conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO worker_heartbeats (worker_id) VALUES (%s) ON CONFLICT DO NOTHING",
                (worker.WORKER_ID,),
            )
        with self.get_db_connection() as conn:
            stale_claim = worker.claim_job(conn)
            self.assertEqual(stale_claim["id"], job_id)
            with conn, conn.cursor() as cur:
                cur.execute("UPDATE jobs SET claimed_at = claimed_at + INTERVAL '1 second' WHERE id = %s", (job_id,))
        worker.execute_job(stale_claim)
        self.assertEqual(self.api.get_job_status(job_id)["status"], "claimed")
        self.assertEqual([row["event_type"] for row in self.api.get_job_timeline(job_id)], ["submitted", "claimed"])


    def test_live_demo_http(self):
        import requests

        origin = "https://kronos.example"
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            url = f"http://127.0.0.1:{listener.getsockname()[1]}"
            server = subprocess.Popen(
                [sys.executable, "-m", "uvicorn", "api.main:app", "--fd", str(listener.fileno()), "--no-access-log"],
                cwd=ROOT, pass_fds=(listener.fileno(),),
                env={**os.environ, "DEMO_ALLOWED_ORIGINS": origin},
                stdout=subprocess.DEVNULL,
            )
            self.addCleanup(self.stop, server)
            def ready():
                try:
                    return requests.get(f"{url}/health", timeout=1).ok
                except requests.RequestException:
                    return False

            self.wait_for(ready, "HTTP API startup")
            headers = {
                "Origin": origin, "Access-Control-Request-Method": "POST",
                "Access-Control-Request-Headers": "content-type",
            }
            cors = requests.options(f"{url}/demo/workflows", headers=headers, timeout=2)
            self.assertEqual(cors.headers["Access-Control-Allow-Origin"], origin)

            # Concurrent requests with one key must return the same pair of jobs.
            request = {"request_id": str(uuid4())}

            def submit():
                result = requests.post(f"{url}/demo/workflows", json=request, timeout=3)
                result.raise_for_status()
                workflow = result.json()
                return workflow["validation_id"], workflow["report_id"]

            with ThreadPoolExecutor(max_workers=4) as executor:
                ids = set(executor.map(lambda _: submit(), range(4)))
            self.assertEqual(len(ids), 1)
            validation_id, job_id = ids.pop()
            queued = requests.get(f"{url}/jobs/{job_id}", timeout=2)
            queued.raise_for_status()
            self.assertIsNone(queued.json()["result"])
            self.assertEqual(queued.json()["status"], "pending")
            self.launch("worker/worker.py")
            self.wait_for(lambda: self.status(job_id, "succeeded"), "live demo job completion")

            def get(path):
                response = requests.get(f"{url}{path}", timeout=2)
                response.raise_for_status()
                return response

            events = get(f"/jobs/{job_id}/timeline").json()
            self.assertEqual([row["event_type"] for row in events], ["submitted", "claimed", "started", "succeeded"])
            job = get(f"/jobs/{job_id}").json()
            validated = get(f"/jobs/{validation_id}").json()
            self.assertEqual(job["result"], EXPECTED_REPORT)
            self.assertEqual(validated["result"]["orders"], get("/static/sample-orders.json").json())
            self.assertEqual(validated["result"]["rejected"], EXPECTED_REJECTIONS)
            self.assertEqual(validated["payload"]["csv"], get("/static/sales-import.csv").text)
            self.assertEqual([item["id"] for item in get(f"/jobs/{job_id}/dependencies").json()], [validation_id])
            self.assertEqual(get("/static/recorded-run.json").json()["events"][-1]["event_type"], "succeeded")
