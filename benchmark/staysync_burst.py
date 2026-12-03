"""Run 10 simultaneous requests through the real StaySync and Kronos APIs."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
from uuid import uuid4

import psycopg2
from psycopg2.extras import RealDictCursor
import requests

from run import ROOT, positive, wait_for


def until(check, description, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := check():
            return result
        time.sleep(0.05)
    raise RuntimeError(f"Timed out waiting for {description}")


def stop(process):
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def launch(stack, command, **options):
    process = subprocess.Popen(command, cwd=ROOT, **options)
    stack.callback(stop, process)
    return process


def query(conn, sql, args=()):
    with conn.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute(sql, args)
        return cursor.fetchall()


def call(base, scenario, method, tail="", **options):
    return requests.request(
        method, f"{base}/api/complaints/{scenario['complaint_id']}/triage{tail}",
        headers={"Authorization": "Bearer " + scenario["token"]}, timeout=6, **options,
    )


def submit(base, scenario, start):
    request_id = str(uuid4())
    start.wait(timeout=5)
    submitted = time.monotonic()
    response = call(base, scenario, "POST", json={"requestId": request_id})
    if response.status_code != 202:
        raise RuntimeError(f"StaySync refused triage from {scenario['property']}: {response.status_code} {response.text}")
    return {**scenario, "request_id": request_id, "job_id": response.json()["jobId"],
            "enqueue_ms": round((time.monotonic() - submitted) * 1000, 1)}


def exercise(conn, base, queue, scenarios, workers, options):
    barrier = threading.Barrier(len(scenarios))
    with ThreadPoolExecutor(max_workers=len(scenarios)) as clients:
        jobs = list(clients.map(lambda scenario: submit(base, scenario, barrier), scenarios))
    job_ids = [item["job_id"] for item in jobs]
    assert len(set(job_ids)) == 10
    retry = call(base, jobs[0], "POST", json={"requestId": jobs[0]["request_id"]})
    assert retry.status_code == 202 and retry.json()["jobId"] == job_ids[0]
    foreign_admin = {**jobs[0], "token": jobs[2]["token"]}
    assert call(base, foreign_admin, "GET", f"/{job_ids[0]}").status_code == 404
    assert requests.get(f"{queue}/jobs/{job_ids[0]}", timeout=3).status_code == 404
    assert requests.get(f"{queue}/jobs/{job_ids[0]}/timeline", timeout=3).json() == []
    assert requests.get(f"{queue}/internal/triage/jobs/{job_ids[0]}", timeout=3).status_code == 401

    def read_jobs():
        return query(conn, "SELECT id, status, worker_id, attempts, error FROM jobs WHERE id = ANY(%s)", (job_ids,))

    killed_worker = None
    if options.crash_worker:
        target = min(10, options.workers * options.worker_threads)

        def active_wave():
            running = [job for job in read_jobs() if job["status"] == "running"]
            return running if len(running) >= target else None

        killed_worker = until(active_wave, "worker slots to fill")[0]["worker_id"]
        for process, log in workers:
            if f"Starting worker {killed_worker} " in log.read_text():
                process.kill()
                process.wait(timeout=5)
                break
        else:
            raise RuntimeError("Could not locate the process that owns the selected jobs")

    def completed_wave():
        results = read_jobs()
        failures = [(job["id"], job["error"]) for job in results if job["status"] == "failed"]
        if failures:
            raise RuntimeError(f"Triage jobs failed: {failures}")
        return results if len(results) == 10 and all(job["status"] == "succeeded" for job in results) else None

    final_jobs = until(completed_wave, "all ten recommendations", timeout=35)
    for job in jobs:
        response = call(base, job, "GET", f"/{job['job_id']}")
        response.raise_for_status()
        assert [item["id"] for item in response.json()["recommendation"]["evidence"]] == [job["evidence_id"]]
    assert requests.get(f"{base}/__fixture/results-count", timeout=5).json()["count"] == 10

    events = query(conn, """
        SELECT job_id, event_type, worker_id, created_at
        FROM job_events WHERE job_id = ANY(%s) ORDER BY created_at, id
    """, (job_ids,))
    origin = events[0]["created_at"]
    tracks = {job_id: [] for job_id in job_ids}
    active = set()
    workers_used = set()
    peak = 0
    for event in events:
        job_id, kind = event["job_id"], event["event_type"]
        tracks[job_id].append({
            "event": kind, "worker": event["worker_id"],
            "elapsed_ms": round((event["created_at"] - origin).total_seconds() * 1000),
        })
        if kind == "started":
            active.add(job_id)
            workers_used.add(event["worker_id"])
            peak = max(peak, len(active))
        elif kind in ("succeeded", "failed", "retried", "requeued_by_watchdog"):
            active.discard(job_id)

    recovered = sum(any(event["event"] == "requeued_by_watchdog" for event in track) for track in tracks.values())
    if killed_worker:
        assert recovered > 0
        for job in final_jobs:
            if any(event["event"] == "requeued_by_watchdog" for event in tracks[job["id"]]):
                assert job["worker_id"] != killed_worker and job["attempts"] >= 2

    return {
        "admins": 10, "properties": 5, "workers": options.workers, "slots_per_worker": options.worker_threads,
        "peak_running": peak, "workers_used": len(workers_used), "completed": len(final_jobs),
        "saved_recommendations": 10, "recovered_jobs": recovered, "stopped_worker": killed_worker,
        "max_enqueue_ms": max(job["enqueue_ms"] for job in jobs),
        "elapsed_ms": max(track[-1]["elapsed_ms"] for track in tracks.values()),
        "jobs": [{**{field: job[field] for field in ("property", "admin", "job_id")},
                  "events": tracks[job["job_id"]]} for job in jobs],
    }


def run(options):
    node_script = ROOT / "benchmark" / "staysync_fixture.cjs"
    with tempfile.TemporaryDirectory(prefix="kronos-staysync-") as logs, ExitStack() as stack:
        work = Path(logs)
        env = {
            **os.environ, "KRONOS_SERVICE_TOKEN": secrets.token_hex(32),
            "STAYSYNC_WORKER_TOKEN": secrets.token_hex(32), "JWT_SECRET": secrets.token_hex(32),
            "OPENAI_API_KEY": "fixture-only", "WORKER_THREADS": str(options.worker_threads),
            "HEARTBEAT_INTERVAL_SECONDS": "0.25", "HEARTBEAT_TIMEOUT_SECONDS": "2", "WATCHDOG_POLL_SECONDS": "0.2",
        }
        mongo_home = work / "mongo"
        mongo_home.mkdir()
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            mongo_port = reservation.getsockname()[1]
        launch(stack, ["mongod", "--dbpath", str(mongo_home), "--bind_ip", "127.0.0.1",
                       "--port", str(mongo_port), "--logpath", str(work / "mongo.log")])
        env["TEST_MONGO_URI"] = f"mongodb://127.0.0.1:{mongo_port}/staysync_fixture"
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            queue = f"http://127.0.0.1:{listener.getsockname()[1]}"
            launch(stack, [sys.executable, "-m", "uvicorn", "api.main:app", "--fd", str(listener.fileno()),
                           "--no-access-log"], pass_fds=(listener.fileno(),), env=env, stdout=subprocess.DEVNULL)
        wait_for(queue + "/health", lambda data: data["status"] == "ok")
        ready = work / "fixture.json"
        launch(stack, ["node", str(node_script), str(options.staysync), str(ready)],
               env={**env, "KRONOS_URL": queue})
        fixture = until(lambda: json.loads(ready.read_text()) if ready.exists() else None, "StaySync fixture")
        base = f"http://127.0.0.1:{fixture['port']}"
        env["STAYSYNC_API_URL"] = base

        workers = []
        for index in range(options.workers):
            log = work / f"worker-{index}.log"
            with log.open("w") as output:
                worker = launch(stack, [sys.executable, "-u", "worker/worker.py"],
                                env=env, stdout=output, stderr=subprocess.STDOUT)
            workers.append((worker, log))
        launch(stack, [sys.executable, "-u", "worker/watchdog.py"], env=env, stdout=subprocess.DEVNULL)
        wait_for(queue + "/metrics", lambda data: data["active_workers"] == options.workers)
        with closing(psycopg2.connect(os.environ["DATABASE_URL"])) as conn:
            conn.autocommit = True
            return exercise(conn, base, queue, fixture["scenarios"], workers, options)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--staysync", type=lambda value: Path(value).resolve(), default=ROOT.parent / "StaySync")
    parser.add_argument("--workers", type=positive, default=5)
    parser.add_argument("--worker-threads", type=positive, default=2)
    parser.add_argument("--crash-worker", action="store_true")
    parser.add_argument("--output", type=Path)
    options = parser.parse_args()
    if options.crash_worker and options.workers < 2:
        parser.error("--crash-worker requires at least two worker processes")
    if not os.environ.get("KRONOS_TEST_DATABASE_URL"):
        parser.error("run this through scripts/with-local-postgres.sh")
    os.environ["DATABASE_URL"] = os.environ["KRONOS_TEST_DATABASE_URL"]
    subprocess.run([sys.executable, "init_db.py"], check=True, cwd=ROOT)
    report = run(options)
    encoded = json.dumps(report, indent=2) + "\n"
    if options.output:
        options.output.write_text(encoded)
    print(json.dumps({key: value for key, value in report.items() if key != "jobs"}, indent=2))


if __name__ == "__main__":
    main()
