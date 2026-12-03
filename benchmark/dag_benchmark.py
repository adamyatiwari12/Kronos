"""Verify dependency ordering for a reproducible job graph on a running Kronos stack."""

import argparse
from collections import defaultdict
from contextlib import closing
import json
import os
import random
import time
from uuid import uuid4

import psycopg2
import requests


SHAPES = ("linear", "diamond", "tree", "random")
TERMINAL = ("succeeded", "failed")


def build_graph(size, shape, seed):
    """Return each node's predecessors in submission order."""
    if shape == "linear":
        return [()] + [(node - 1,) for node in range(1, size)]
    if shape == "tree":
        return [()] + [((node - 1) // 2,) for node in range(1, size)]
    if shape == "diamond":
        parents = [()]
        while len(parents) + 3 <= size:
            fork = len(parents) - 1
            parents.extend([(fork,), (fork,), (fork + 1, fork + 2)])
        parents.extend((node - 1,) for node in range(len(parents), size))
        return parents
    if shape != "random":
        raise ValueError(f"Unknown graph shape: {shape}")
    rng = random.Random(seed)
    parents = []
    for node in range(size):
        count = rng.randint(0, min(node, 3))
        parents.append(tuple(sorted(rng.sample(range(node), count))))
    return parents


def graph_depth(graph):
    depths = []
    for parents in graph:
        depths.append(max((depths[parent] + 1 for parent in parents), default=0))
    return max(depths)


def read_statuses(conn, job_ids, run_id):
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT id, status FROM jobs
            WHERE id = ANY(%s) AND payload->>'dag_run_id' = %s
            """,
            (job_ids, run_id),
        )
        return dict(cur.fetchall())


def submit_graph(client, url, conn, graph, run_id, deadline):
    job_ids = []
    for parents in graph:
        request = {
            "type": "send_email",
            "payload": {"dag_run_id": run_id},
            "depends_on": [job_ids[parent] for parent in parents],
        }
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"Submission timed out after {len(job_ids)} of {len(graph)} jobs.")
            response = client.post(f"{url}/jobs", json=request, timeout=min(5, remaining))
            if response.status_code != 429:
                response.raise_for_status()
                job_ids.append(response.json()["id"])
                break
            retry_delay = max(0.05, response.json().get("retry_after_ms", 1000) / 1000)
            time.sleep(min(retry_delay, max(0, deadline - time.monotonic())))
        if len(job_ids) == 1 and not read_statuses(conn, job_ids, run_id):
            raise ValueError("The API submitted a job that this database cannot see. Use the API's database.")
    return job_ids


def wait_for_jobs(conn, job_ids, run_id, deadline):
    while True:
        statuses = read_statuses(conn, job_ids, run_id)
        if len(statuses) != len(job_ids) or "failed" in statuses.values():
            return statuses, False
        if all(status in TERMINAL for status in statuses.values()):
            return statuses, False
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return statuses, True
        time.sleep(min(0.25, remaining))


def verify_events(conn, graph, job_ids, statuses):
    events = defaultdict(lambda: defaultdict(list))
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT job_id, event_type, id FROM job_events
            WHERE job_id = ANY(%s) AND event_type IN ('claimed', 'started', 'succeeded')
            ORDER BY id
            """,
            (job_ids,),
        )
        for job_id, event_type, event_id in cur:
            events[job_id][event_type].append(event_id)

    # Parent success is recorded within the transaction that makes the child eligible.
    # Event IDs capture this order even if transaction timestamps tie.
    violations = 0
    for child, parents in enumerate(graph):
        claims = events[job_ids[child]]["claimed"]
        if claims:
            for parent in parents:
                successes = events[job_ids[parent]]["succeeded"]
                violations += int(not successes or successes[0] >= claims[0])

    repeated_starts = sum(len(events[job_id]["started"]) > 1 for job_id in job_ids)
    incomplete_timelines = sum(
        any(len(events[job_id][event]) != 1 for event in ("claimed", "started", "succeeded"))
        for job_id in job_ids if statuses.get(job_id) == "succeeded"
    )
    return {
        "dependency_violations": violations,
        "jobs_with_repeated_starts": repeated_starts,
        "succeeded_jobs_with_invalid_timeline": incomplete_timelines,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shape", choices=SHAPES, default="diamond")
    parser.add_argument("--jobs", type=int, default=10)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--timeout", type=int, help="Total seconds for submission and completion")
    parser.add_argument("--url", default="http://127.0.0.1:8000", help="Kronos API base URL")
    parser.add_argument("--database-url", default=os.environ.get("DATABASE_URL"))
    args = parser.parse_args()
    if args.jobs < 1 or (args.timeout is not None and args.timeout < 1):
        parser.error("--jobs and --timeout must be positive")
    if not args.database_url:
        parser.error("set DATABASE_URL or pass --database-url for the running Kronos stack")

    graph = build_graph(args.jobs, args.shape, args.seed)
    run_id = uuid4().hex
    timeout = args.timeout if args.timeout is not None else max(30, args.jobs * 2)
    url = args.url.rstrip("/")
    try:
        with closing(psycopg2.connect(args.database_url, connect_timeout=5)) as conn, requests.Session() as client:
            conn.autocommit = True
            metrics = client.get(f"{url}/metrics", timeout=5)
            metrics.raise_for_status()
            workers = metrics.json()["active_workers"]
            started = time.monotonic()
            deadline = started + timeout
            job_ids = submit_graph(client, url, conn, graph, run_id, deadline)
            statuses, timed_out = wait_for_jobs(conn, job_ids, run_id, deadline)
            elapsed = time.monotonic() - started
            checks = verify_events(conn, graph, job_ids, statuses)
    except (requests.RequestException, psycopg2.Error, TimeoutError, ValueError) as error:
        parser.exit(1, f"Dependency benchmark {run_id} failed: {error}\n")

    succeeded = sum(status == "succeeded" for status in statuses.values())
    failed = sum(status == "failed" for status in statuses.values())
    print(json.dumps({
        "run_id": run_id,
        "shape": args.shape,
        "seed": args.seed,
        "jobs": args.jobs,
        "edges": sum(map(len, graph)),
        "longest_dependency_path_edges": graph_depth(graph),
        "job_type": "send_email",
        "active_workers_at_start": workers,
        "elapsed_seconds": round(elapsed, 3),
        "succeeded": succeeded,
        "failed": failed,
        "unfinished": len(statuses) - succeeded - failed,
        "missing": args.jobs - len(statuses),
        "timed_out": timed_out,
        **checks,
    }, indent=2))
    return int(timed_out or succeeded != args.jobs or any(checks.values()))


if __name__ == "__main__":
    raise SystemExit(main())
