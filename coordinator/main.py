from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from uuid import UUID
from contextlib import asynccontextmanager
from coordinator import database
import json
import asyncio
from coordinator.fault_detector import run_fault_detector
import logging
logging.basicConfig(level=logging.INFO)
from coordinator.scheduler import run_scheduler
from typing import Literal

@asynccontextmanager
async def lifespan(app: FastAPI):
    await database.connect()
    async with database.get_pool().acquire() as conn:
        version = await conn.fetchval("SELECT version();")
        print(f"Connected: {version.split(',')[0]}")

    fault_task = asyncio.create_task(run_fault_detector())
    scheduler_task = asyncio.create_task(run_scheduler())
    yield

    for task in (scheduler_task, fault_task):
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    await database.disconnect()


app = FastAPI(title= "ComputeLend Coordinator", lifespan=lifespan)

class JobSubmit(BaseModel):
    code: str
    input_data: dict = {}

    cpu_limit: float = 1.0 #Minimum CPU Core
    memory_limit_mb: int = 512 #Minimum RAM MBs
    priority: int = 5

class WorkerRegister(BaseModel):
    hostname: str
    ip_address: str
    port: int
    cpu_cores: int
    memory_limit: int

class JobResult(BaseModel):
    worker_id: UUID
    status: Literal["completed", "failed"]
    output: dict | None = None
    error: str | None = None


@app.post("/jobs/{job_id}/result")
async def submit_job_result(job_id: UUID, result: JobResult):
    async with database.get_pool().acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
            """
            UPDATE jobs
            SET status = $1,
                result = $2,
                error = $3,
                completed_at = NOW()
            WHERE id = $4
                AND worker_id = $5
                AND status IN ('dispatched', 'running')
            RETURNING id, status, completed_at
            """,
                result.status,
                json.dumps(result.output) if result.output is not None else None,
                result.error,
                job_id,
                result.worker_id,
            )
            if row is None:
                raise HTTPException(
                status_code=409,
                detail= "Job is not awaiting a result from this worker",
                )
            await conn.execute(
                """
                UPDATE workers
                SET status = 'idle'
                WHERE id = $1 AND status = 'busy'
                """,
                result.worker_id,
            )
    return {"job_id": str(row["id"]), "status": row["status"], "completed_at": row["completed_at"]}

@app.get("/")
def root():
    return {"status": "coordinator running"}
@app.post("/jobs/submit", status_code=201)
async def submit_job(job: JobSubmit):
    async with database.get_pool().acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO jobs (code, input_data,cpu_limit,memory_limit_mb, priority)
            VALUES ($1, $2::jsonb, $3, $4, $5)
            RETURNING id, status, submitted_at
            """,
            job.code,
            json.dumps(job.input_data),
            job.cpu_limit,
            job.memory_limit_mb,
            job.priority,
        )
        return {
        "job_id": str(row["id"]),
        "status": row["status"],
        "submitted_at": row["submitted_at"],
        }

@app.get("/jobs/{job_id}/status")
async def get_job_status(job_id: UUID):
    async with database.get_pool().acquire() as conn:
        row = await conn.fetchrow(
        """
        SELECT id, status, worker_id, retry_count, submitted_at, started_at, completed_at, result, error
        FROM jobs
        WHERE id = $1
        """,
        job_id
        )
        if row is None:
            raise HTTPException(status_code=404, detail="Job not found")

        return dict(row)


@app.post("/workers/register", status_code=201)
async def register_worker(worker: WorkerRegister):
    async with database.get_pool().acquire() as conn:
        row = await conn.fetchrow(
        """
        INSERT INTO workers (hostname, ip_address, port, cpu_cores, memory_mb)
        VALUES ($1, $2, $3, $4, $5)
        RETURNING id, status, registered_at
        """,
            worker.hostname,
            worker.ip_address,
            worker.port,
            worker.cpu_cores,
            worker.memory_limit,
        )
        return{"worker_id": str(row["id"]),
        "status": row["status"],
        "registered_at": row["registered_at"]}

@app.post("/workers/{worker_id}/heartbeat")
async def worker_heartbeat(worker_id: UUID):
    async with database.get_pool().acquire() as conn:
        result = await conn.execute(
        """
        UPDATE workers
        SET last_seen = NOW(), status = CASE WHEN status = 'offline' THEN 'idle' ELSE status END WHERE id = $1
        """,
            worker_id)
    if result == "UPDATE 0":
        raise HTTPException(status_code=404, detail="Worker not found")
    return {"acknowledged": True}

@app.get("/workers")
async def get_workers():
    async with database.get_pool().acquire() as conn:
        workers = await conn.fetch(
        """
        SELECT id, hostname, ip_address, port, cpu_cores, memory_mb, status, last_seen, registered_at
        FROM workers
        ORDER BY last_seen DESC"""
        )
        return [dict(worker) for worker in workers]
