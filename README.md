# ComputeLend

A job queue and scheduler for lending spare computing power. Clients submit jobs to a central coordinator, which assigns them to registered worker machines and recovers when a worker fails.

**Status: work in progress.** Scheduling, dispatch, result reporting and failure recovery work. Workers do **not** run submitted code yet: they wait one second and return placeholder output.

## How it works

```
client ──submit / status──▶ coordinator ──/execute──▶ worker
                               │   ▲                     │
                               │   └─heartbeat / result──┘
                               ▼
                           PostgreSQL
```

- **Coordinator** (FastAPI): the REST API, plus two background loops, a scheduler and a fault detector.
- **Worker** (FastAPI): registers with its CPU count and memory, sends a heartbeat every 10 seconds, accepts jobs and reports results.
- **PostgreSQL**: holds all job and worker state.

A job moves from `queued` to `dispatched` to `completed` or `failed`.

### Scheduling

- The next job is the one with the lowest `priority` number (default 5), then the oldest.
- It goes to an idle worker with enough CPU cores and memory. Each worker holds one job at a time.
- Job and worker rows are locked with `FOR UPDATE SKIP LOCKED`, so the same job or worker is not assigned twice.

### Failure handling

| Failure | What happens |
|---|---|
| The coordinator cannot reach the worker | The job goes back to the queue |
| A worker sends no heartbeat for 30 seconds | It is marked `offline` and its job is requeued |
| No result within the job timeout (300 seconds) | The job is requeued and the worker is freed |
| A result arrives from a worker that does not hold the job | Rejected with `409` |

A job is retried at most twice. The worker also retries sending a result if the coordinator is unreachable.

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/jobs/submit` | Queue a job: `code`, and optionally `input_data`, `cpu_limit`, `memory_limit_mb`, `priority` |
| `GET` | `/jobs/{job_id}/status` | Status, assigned worker, retry count, result or error |
| `POST` | `/jobs/{job_id}/result` | Used by workers to report a result |
| `POST` | `/workers/register` | Used by workers to register |
| `POST` | `/workers/{worker_id}/heartbeat` | Used by workers to stay online |
| `GET` | `/workers` | List workers |

Interactive docs are at <http://localhost:8000/docs> while the coordinator is running.

## Running locally

You need Python 3.10 or newer and Docker (used here only to run PostgreSQL).

**1. Start the database and install dependencies**

```bash
docker compose up -d
python -m venv venv
source venv/bin/activate          # Windows PowerShell: .\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**2. Create the tables** (first run only)

```bash
docker compose exec -T postgres psql -U computelend -d computelend < coordinator/schema.sql
```

PowerShell does not support `<`, so use:

```powershell
Get-Content coordinator/schema.sql | docker compose exec -T postgres psql -U computelend -d computelend
```

**3. Start the coordinator and a worker** in two terminals, with the virtual environment active in each

```bash
uvicorn coordinator.main:app --port 8000
```

```bash
uvicorn worker.main:app --port 8001
```

**4. Submit a job**

```bash
curl -X POST http://localhost:8000/jobs/submit \
  -H "Content-Type: application/json" \
  -d '{"code": "print(1)"}'
```

In PowerShell, use the interactive docs instead. Then check `/jobs/{job_id}/status`.

## Tests

The tests use a separate database. Create it once:

```bash
docker compose exec postgres psql -U computelend -d computelend -c "CREATE DATABASE computelend_test;"
docker compose exec -T postgres psql -U computelend -d computelend_test < coordinator/schema.sql
```

(In PowerShell, pipe the schema with `Get-Content` as above.)

```bash
pytest -v
```

The 12 tests cover the API, scheduling order, capacity matching, result callbacks and recovery. They replace the HTTP dispatch with a stub, so there is also an end-to-end check. With a coordinator and worker running:

```bash
python scripts/smoke.py
```

It leaves test jobs and a fake worker in the development database, and prints commands to reset the jobs.

## Known limitations

- **No code execution or sandboxing.** This is the next major piece.
- **No authentication.** Anyone who can reach the coordinator can submit jobs or register a worker, so run it locally only.
- **One large job can block the queue.** If the first job in line fits no idle worker, the jobs behind it wait.
- **Dispatch retries.** After the last retry fails, the job stays `dispatched` until the timeout marks it `failed`.
- The database address and password are hard-coded for local development.