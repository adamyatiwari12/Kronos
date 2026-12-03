"""Measure a fixed workload while varying local scheduler worker processes."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import math
import os
from pathlib import Path
import platform
import socket
import subprocess
import sys
import time

import psycopg2
import requests

ROOT = Path(__file__).resolve().parents[1]


@contextmanager
def processes():
    children = []

    def launch(*args, **kwargs):
        child = subprocess.Popen([sys.executable, *args], cwd=ROOT, **kwargs)
        children.append(child)
        return child

    try:
        yield launch
    finally:
        for child in reversed(children):
            if child.poll() is None:
                child.terminate()
        for child in reversed(children):
            try:
                child.wait(timeout=8)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


def wait_for(url, predicate, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            response = requests.get(url, timeout=1)
            response.raise_for_status()
            if predicate(response.json()):
                return
        except requests.RequestException:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"Readiness check timed out: {url}")


def submit_and_poll(url, job_type, poll_seconds, timeout):
    started = time.monotonic()
    deadline = started + timeout
    try:
        with requests.Session() as client:
            response = client.post(f"{url}/jobs", json={"type": job_type}, timeout=5)
            if response.status_code != 201:
                return "rejected", None, f"POST /jobs returned {response.status_code}"
            job_id = response.json()["id"]
            while time.monotonic() < deadline:
                response = client.get(f"{url}/jobs/{job_id}", timeout=5)
                response.raise_for_status()
                status = response.json()["status"]
                if status == "succeeded":
                    return status, (time.monotonic() - started) * 1000, None
                if status == "failed":
                    return status, None, None
                time.sleep(poll_seconds)
    except requests.RequestException as error:
        return "request_error", None, str(error)
    return "timed_out", None, None


def run_workload(url, args, count):
    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=args.clients) as executor:
        futures = [
            executor.submit(submit_and_poll, url, args.type, args.poll_seconds, args.timeout)
            for _ in range(args.jobs)
        ]
        outcomes = [future.result() for future in futures]
    duration = time.monotonic() - started
    latencies = sorted(latency for _, latency, _ in outcomes if latency is not None)

    def percentile(value):
        return round(latencies[math.ceil(value * len(latencies)) - 1], 2) if latencies else None

    return {
        "workers": count,
        "wall_time_seconds": round(duration, 3),
        "successful_jobs_per_second": round(len(latencies) / duration, 2),
        "p50_ms": percentile(0.5),
        "p95_ms": percentile(0.95),
        "p99_ms": percentile(0.99),
        "outcomes": {name: sum(status == name for status, _, _ in outcomes) for name in (
            "succeeded", "failed", "rejected", "timed_out", "request_error",
        )},
        "error_samples": list(dict.fromkeys(reason for _, _, reason in outcomes if reason))[:5],
        "successful_latencies_ms": [round(value, 2) for value in latencies],
    }


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=positive, nargs="+", default=[1, 2, 4])
    parser.add_argument("--worker-threads", type=positive, default=2)
    parser.add_argument("--clients", type=positive, default=12)
    parser.add_argument("--jobs", type=positive, default=48)
    parser.add_argument("--type", default="send_email")
    parser.add_argument("--poll-seconds", type=float, default=0.2)
    parser.add_argument("--timeout", type=positive, default=30)
    parser.add_argument("--output", type=Path, default=ROOT / "static" / "benchmark-results.json")
    args = parser.parse_args()
    if args.poll_seconds <= 0:
        parser.error("--poll-seconds must be positive")
    if not os.environ.get("DATABASE_URL"):
        parser.error("set DATABASE_URL to a disposable local database, or use scripts/with-local-postgres.sh")

    subprocess.run([sys.executable, "init_db.py"], cwd=ROOT, check=True)
    with psycopg2.connect(os.environ["DATABASE_URL"]) as conn, conn.cursor() as cur:
        cur.execute("SELECT EXISTS (SELECT 1 FROM jobs), EXISTS (SELECT 1 FROM worker_heartbeats)")
        if any(cur.fetchone()):
            parser.error("use a fresh database with no jobs or registered workers")
        cur.execute("SHOW server_version")
        postgres_version = cur.fetchone()[0]
    conn.close()

    results = []
    with socket.socket() as listener, processes() as launch:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        url = f"http://127.0.0.1:{listener.getsockname()[1]}"
        launch(
            "-m", "uvicorn", "api.main:app", "--fd", str(listener.fileno()), "--no-access-log",
            pass_fds=(listener.fileno(),),
            env={**os.environ, "RATE_LIMIT_CAPACITY": str(max(100, args.jobs))},
        )
        wait_for(f"{url}/health", lambda data: data["status"] == "ok")
        for count in args.workers:
            with processes() as launch_worker:
                for _ in range(count):
                    launch_worker("worker/worker.py", env={**os.environ, "WORKER_THREADS": str(args.worker_threads)}, stdout=subprocess.DEVNULL)
                wait_for(f"{url}/metrics", lambda data: data["active_workers"] == count)
                result = run_workload(url, args, count)
                results.append(result)
                print(f"{count} worker(s): {result['successful_jobs_per_second']} successful jobs/s · {result['outcomes']}", flush=True)
                if result["outcomes"]["succeeded"] != args.jobs:
                    break

    report = {
        "workload": {
            "jobs": args.jobs,
            "job_type": args.type,
            "clients": args.clients,
            "worker_threads": args.worker_threads,
            "worker_counts": args.workers,
            "poll_seconds": args.poll_seconds,
            "job_timeout_seconds": args.timeout,
            "api_rate_limit_capacity": max(100, args.jobs),
        },
        "environment": {
            "platform": platform.platform(),
            "logical_cpus": os.cpu_count(),
            "python": platform.python_version(),
            "postgresql": postgres_version,
        },
        "results": results,
    }
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    return int(len(results) != len(args.workers) or any(row["outcomes"]["succeeded"] != args.jobs for row in results))


if __name__ == "__main__":
    sys.exit(main())
