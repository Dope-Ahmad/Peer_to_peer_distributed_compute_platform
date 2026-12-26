#!/usr/bin/env python
"""
scripts/smoke.py - end-to-end check of the live ComputeLend system.

Verifies the one thing pytest cannot: that the coordinator and a worker,
running as two separate processes, actually talk to each other over HTTP.
The test suite stubs out _dispatch_to_worker entirely, so every fix that
lives inside that function is unverified until this script passes.

Run it with the coordinator and at least one worker already running.
Nothing here touches the database directly; it only uses the public API.

    python scripts/smoke.py
    python scripts/smoke.py --coordinator http://127.0.0.1:8000
"""

import argparse
import sys
import time

import httpx

DEFAULT_COORDINATOR = "http://127.0.0.1:8000"

# Status values that mean "the job is finished". 'done' is accepted as well as
# 'completed' so this keeps working whichever word you settled on.
TERMINAL = {"completed", "done", "failed", "timeout"}

passes = 0
failures = 0
warnings = 0
created_jobs = []


def ok(msg):
    global passes
    passes += 1
    print(f"  PASS   {msg}")


def fail(msg):
    global failures
    failures += 1
    print(f"  FAIL   {msg}")


def warn(msg):
    global warnings
    warnings += 1
    print(f"  WARN   {msg}")


def info(msg):
    print(f"         {msg}")


def heading(msg):
    print(f"\n{msg}")
    print("  " + "-" * (len(msg) + 2))


def wait_for(poll, predicate, timeout=15.0, interval=0.4):
    """Poll until predicate(value) is true. Returns (succeeded, last_value)."""
    deadline = time.monotonic() + timeout
    last = poll()
    while True:
        if predicate(last):
            return True, last
        if time.monotonic() >= deadline:
            return False, last
        time.sleep(interval)
        last = poll()


# ----------------------------------------------------------------------------
# Phase 0 - is anything running at all
# ----------------------------------------------------------------------------

def preflight(client, base):
    heading("[0] Preflight")

    try:
        client.get(f"{base}/").raise_for_status()
    except httpx.HTTPError as e:
        fail(f"Coordinator not reachable at {base} ({e.__class__.__name__})")
        info("Start it:   uvicorn coordinator.main:app --reload --port 8000")
        return None
    ok(f"Coordinator responding at {base}")

    workers = client.get(f"{base}/workers").json()
    live = [w for w in workers if w["status"] in ("idle", "busy")]

    if not live:
        fail("No live workers registered")
        info("Start one:  uvicorn worker.main:app --port 8001")
        info("If a worker IS running, it failed to register - check its log.")
        return None

    for w in live:
        ok(f"Worker {w['hostname']}: {w['status']}, "
           f"{w['cpu_cores']} cores, {w['memory_mb']} MB")

    if not any(w["status"] == "idle" for w in live):
        warn("Every live worker is 'busy' - nothing can be scheduled")
        info("Until the result callback exists, a worker that accepts a job is")
        info("never set back to idle: it answers 202, runs the stub and reports")
        info("nothing. It keeps heartbeating, so the fault detector never frees it")
        info("either. That costs one worker per run of this script.")
        info("")
        info("Restart the worker process, or clear it directly:")
        info("  docker compose exec postgres psql -U computelend -d computelend \\")
        info("    -c \"UPDATE workers SET status='idle' WHERE status='busy';\"")

    return live


# ----------------------------------------------------------------------------
# Phase 1 - a job should travel to a real worker and come back
# ----------------------------------------------------------------------------

def happy_path(client, base):
    heading("[1] Happy path - job reaches a real worker")

    submitted = client.post(f"{base}/jobs/submit", json={
        "code": "def run(x):\n    return x * 2",
        "input_data": {"x": 21},
        "priority": 1,
    })
    if submitted.status_code != 201:
        fail(f"Submit returned {submitted.status_code}: {submitted.text[:200]}")
        return
    job_id = submitted.json()["job_id"]
    created_jobs.append(job_id)
    ok(f"Submitted job {job_id[:8]}")

    def status():
        return client.get(f"{base}/jobs/{job_id}/status").json()

    left_queue, s = wait_for(status, lambda s: s["status"] != "queued", timeout=15)
    if not left_queue:
        fail("Job never left 'queued' after 15s")
        info("The scheduler is not picking it up, or no worker has enough capacity.")
        info("Check the coordinator log for 'Scheduler Error'.")
        return
    ok(f"Dispatched - status '{s['status']}', worker {str(s['worker_id'])[:8]}")
    info("The worker terminal should now show 'Got the job' and 'Executing job'.")

    finished, s = wait_for(status, lambda s: s["status"] in TERMINAL, timeout=20)

    if not finished:
        warn(f"Job is still '{s['status']}' after 20s - it never reported back")
        info("Expected if you have not built the result callback yet (stages 03-05).")
        info("If you have built it: the worker is not reporting. Check its log for")
        info("'Result callback ... failed' or 'Gave up reporting result'.")
        info("")
        info(f"Worker {str(s['worker_id'])[:8]} is now stuck 'busy' holding this job")
        info("and will stay that way. It is healthy and heartbeating, so the fault")
        info("detector will never touch it. This is the exact gap the result")
        info("callback and the timeout sweep close.")
        return

    if s["status"] in ("completed", "done"):
        ok(f"Job finished - status '{s['status']}'")
    else:
        warn(f"Job finished as '{s['status']}' rather than completed")
        if s.get("error"):
            info(f"error: {s['error']}")

    if "result" not in s:
        warn("No 'result' field in the status response")
        info("Add result, error to the SELECT in get_job_status, or nothing can")
        info("ever read a job's output back.")
    elif s["result"] is None and s["status"] in ("completed", "done"):
        warn("Job completed but 'result' is empty")
    elif s["result"] is not None:
        ok(f"Result stored and readable: {str(s['result'])[:60]}")

    if s.get("completed_at"):
        ok("completed_at is set")
    elif "completed_at" in s:
        warn("completed_at is still null on a finished job")


# ----------------------------------------------------------------------------
# Phase 2 - a dispatch that fails must put the job back
# ----------------------------------------------------------------------------

def dispatch_failure(client, base, live_workers):
    heading("[2] Dispatch failure - recovery should requeue the job")

    # Register a worker at a port where nothing is listening, with more capacity
    # than any real worker. The job below then fits ONLY this one, so the
    # scheduler is guaranteed to pick it regardless of heartbeat timing.
    big_cpu = max(w["cpu_cores"] for w in live_workers) + 8
    big_mem = max(w["memory_mb"] for w in live_workers) + 8192

    body = {
        "hostname": "phantom-unreachable",
        "ip_address": "127.0.0.1",
        "port": 9,
        "cpu_cores": big_cpu,
        "memory_limit": big_mem,
    }
    registered = client.post(f"{base}/workers/register", json=body)
    if registered.status_code == 422:
        # The WorkerRegister model was renamed memory_limit -> memory_mb.
        body.pop("memory_limit")
        body["memory_mb"] = big_mem
        registered = client.post(f"{base}/workers/register", json=body)

    if registered.status_code != 201:
        fail(f"Could not register the phantom worker: "
             f"{registered.status_code} {registered.text[:200]}")
        return
    phantom_id = registered.json()["worker_id"]
    ok(f"Registered phantom worker {phantom_id[:8]} on a dead port")

    submitted = client.post(f"{base}/jobs/submit", json={
        "code": "# this job can only be assigned to the phantom",
        "cpu_limit": float(big_cpu - 4),
        "memory_limit_mb": big_mem - 4096,
        "priority": 1,
    })
    job_id = submitted.json()["job_id"]
    created_jobs.append(job_id)
    ok(f"Submitted job {job_id[:8]} that only the phantom can take")

    def status():
        return client.get(f"{base}/jobs/{job_id}/status").json()

    sent, s = wait_for(status, lambda s: s["status"] == "dispatched", timeout=15)
    if not sent:
        fail(f"Job never reached 'dispatched' (stuck at '{s['status']}')")
        info("The scheduler did not choose the phantom. Check capacity matching.")
        return
    ok("Dispatched to the unreachable worker - the POST is about to fail")

    # Do NOT poll for status == 'queued'. When the dispatch fails the job is
    # requeued and _schedule_pending_job returns 1, so run_scheduler skips its
    # sleep and re-dispatches within milliseconds. The 'queued' state is almost
    # never observable from outside.
    #
    # retry_count is the durable evidence instead: it is incremented in the same
    # transaction as the worker reset, so a value above zero proves that whole
    # transaction committed. If the trailing comma were still in the workers
    # UPDATE, the statement would raise, the transaction would roll back, and
    # this would stay at 0 forever.
    back, s = wait_for(status, lambda s: s.get("retry_count", 0) >= 1, timeout=20)

    if back:
        ok(f"Recovery transaction committed - retry_count={s['retry_count']}")
        info("The coordinator log should show 'Dispatch of job ... failed'")
        info("followed by 'Requeued job ... after failed dispatch'.")

        if s["retry_count"] > 2:
            warn(f"retry_count reached {s['retry_count']}, past the usual max_retries of 2")
            info("_reque_after_failed_dispach has no retry cap, unlike")
            info("_check_for_dead_workers. A job that can never be dispatched is")
            info("retried forever. Mirror the fault detector's guard:")
            info("    WHERE id = $1 AND status = 'dispatched'")
            info("      AND retry_count < max_retries")
            info("plus a second statement marking the exhausted ones 'failed'.")
    else:
        fail(f"retry_count is still {s.get('retry_count')} - the requeue never committed")
        info("")
        info("Status right now is '" + str(s.get("status")) + "'.")
        info("A retry_count stuck at 0 means the recovery transaction rolled back.")
        info("The usual cause is a trailing comma in _reque_after_failed_dispach:")
        info("")
        info("    UPDATE workers")
        info("    SET status = 'idle',      <-- comma before WHERE")
        info("    Where id = $1 AND status = 'busy'")
        info("")
        info("Check the coordinator log for: syntax error at or near \"Where\"")

    info("")
    info("The phantom stops being chosen once it is marked offline, ~30s from now.")


# ----------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--coordinator", default=DEFAULT_COORDINATOR,
                        help=f"coordinator base URL (default {DEFAULT_COORDINATOR})")
    parser.add_argument("--skip-failure", action="store_true",
                        help="run only the happy path")
    args = parser.parse_args()
    base = args.coordinator.rstrip("/")

    print("ComputeLend smoke test")
    print(f"coordinator: {base}")

    with httpx.Client(timeout=10.0) as client:
        live = preflight(client, base)
        if live is None:
            print("\nPreflight failed - nothing else can run.")
            return 2

        happy_path(client, base)

        if not args.skip_failure:
            dispatch_failure(client, base, live)

    print()
    print("=" * 56)
    print(f"  {passes} passed, {failures} failed, {warnings} warnings")
    print("=" * 56)

    if created_jobs:
        ids = ", ".join(f"'{j}'" for j in created_jobs)
        psql = "docker compose exec postgres psql -U computelend -d computelend -c"
        print("\nThis run left state behind. To reset it:")
        print(f"  {psql} \"DELETE FROM jobs WHERE id IN ({ids});\"")
        print(f"  {psql} \"UPDATE workers SET status='idle' WHERE status='busy';\"")

    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())