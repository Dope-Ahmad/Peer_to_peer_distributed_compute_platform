import pytest
import pytest_asyncio
from coordinator.main import app
from httpx import AsyncClient, ASGITransport

pytestmark = pytest.mark.asyncio

async def _client():
    transport = ASGITransport(app=app)
    return AsyncClient(transport=transport, base_url='http://test')

async def test_submit_job_201_persists(clean_db):
    async with await _client() as client:
        response = await client.post("/jobs/submit",
                                     json={"code":"print('Hello World')",
                                           "input_data": {"go":1}})
        assert response.status_code == 201
        body = response.json()
        assert "job_id" in body
        assert body["status"] == 'queued'

        row = await clean_db.fetchrow(
        """
        SELECT code, status FROM jobs WHERE id = $1
        """, __import__('uuid').UUID(body['job_id'])
        )
        assert row is not None
        assert row['status'] == 'queued'

async def test_get_status_unknown_job_returns_404(clean_db):
    async with await _client() as client:
        response = await client.get("/jobs/00000000-0000-0000-0000-000000000000/status")
    assert response.status_code == 404

async def test_get_status_malformed_uuid_returns_422(clean_db):
    async with await _client() as client:
        response = await client.get("/jobs/not-a-uuid/status")
    assert response.status_code == 422

async def test_register_worker_persists(clean_db):
    async with await _client() as client:
        response = await client.post(
            "/workers/register",
            json={
                "hostname": "test-box",
                "ip_address": "127.0.0.1",
                "port": 8001,
                "cpu_cores": 4,
                "memory_limit": 8192,
            },
        )

    assert response.status_code == 201
    count = await clean_db.fetchval("SELECT COUNT(*) FROM workers")
    assert count == 1

import json
from uuid import UUID
from coordinator.scheduler import _schedule_pending_job


async def test_result_callback_completes_job_and_frees_worker(clean_db):
    async with await _client() as client:
        submitted = await client.post("/jobs/submit",
                                      json={"code": "print(1)"})
        job_id = submitted.json()["job_id"]

        registered = await client.post("/workers/register", json={
            "hostname": "cb-worker", "ip_address": "127.0.0.1",
            "port": 8001, "cpu_cores": 4, "memory_limit": 8192,
        })
        worker_id = registered.json()["worker_id"]

        assert await _schedule_pending_job() == 1
        posted = await client.post(f"/jobs/{job_id}/result", json={
            "worker_id": worker_id,
            "status": "completed",
            "output": {"stdout": "1"},
        })
        assert posted.status_code == 200

        status = (await client.get(f"/jobs/{job_id}/status")).json()
        assert status["status"] == "completed"
        assert status["completed_at"] is not None

    stored = await clean_db.fetchval(
        "SELECT result FROM jobs WHERE id = $1", UUID(job_id))
    assert json.loads(stored)["stdout"] == "1"

    assert await clean_db.fetchval(
        "SELECT status FROM workers WHERE id = $1", UUID(worker_id)
    ) == "idle"

async def test_result_from_wrong_worker_is_rejected(clean_db):
    async with await _client() as client:
        submitted = await client.post("/jobs/submit", json={"code": "print(1)"})
        job_id = submitted.json()["job_id"]

        await client.post("/workers/register", json={
            "hostname": "real-worker", "ip_address": "127.0.0.1",
            "port": 8001, "cpu_cores": 4, "memory_limit": 8192,
        })

        assert await _schedule_pending_job() == 1

        posted = await client.post(f"/jobs/{job_id}/result", json={
            "worker_id": "00000000-0000-0000-0000-000000000000",
            "status": "completed",
            "output": {},
        })
        assert posted.status_code == 409

    job = await clean_db.fetchrow(
        "SELECT status, result, completed_at FROM jobs WHERE id = $1",
        UUID(job_id),
    )
    assert job["status"] == "dispatched"
    assert job["result"] is None
    assert job["completed_at"] is None

    assert await clean_db.fetchval("SELECT status FROM workers") == "busy"