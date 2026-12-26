import asyncio
import logging
from coordinator.database import get_pool


logger = logging.getLogger(__name__)

HEARTBEAT_INTERVAL = 30
CHECK_INTERVAL_SEC = 10

async def run_fault_detector():
    logger.info("Starting fault detector")
    while True:
        try:
            await _check_for_dead_workers()
            await _check_for_timed_out_jobs()
        except Exception as e:
            logger.error(f"Fault detector error: {e}")
        await asyncio.sleep(CHECK_INTERVAL_SEC)

async def _check_for_dead_workers():
    pool = get_pool()
    async with pool.acquire() as conn:
        dead_workers = await conn.fetch(
        """
        UPDATE workers
        SET status = 'offline'
        WHERE status != 'offline' AND last_seen < NOW() - INTERVAL '{timeout} seconds'
        RETURNING id, hostname
        """.format(timeout=HEARTBEAT_INTERVAL)
        )
        if not dead_workers:
            return

        for worker in dead_workers:
            logger.warning(
            f"Worker {worker['hostname']} ({worker['id']}) "
            f"marked offline - no heartbeat in {HEARTBEAT_INTERVAL} seconds)"
            )
        dead_workers_ids = [w['id'] for w in dead_workers]

        requeue = await conn.fetch(
        """
        UPDATE jobs
        SET status = 'queued', worker_id = NULL, retry_count = retry_count + 1
        WHERE worker_id = ANY($1::uuid[]) 
            AND status IN ('dispatched', 'running') 
            AND retry_count < max_retries
        RETURNING id
        """, dead_workers_ids,
        )

        await conn.execute(
        """
        UPDATE jobs
        SET status = 'failed'
        WHERE worker_id = ANY($1::uuid[])
            AND status IN ('dispatched', 'running')
            AND retry_count >= max_retries
        """, dead_workers_ids,
        )

        if requeue:
            logger.info(f"Requeued {len(requeue)} jobs from dead workers")

async def _check_for_timed_out_jobs():
    pool = get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            overdue = await conn.fetch(
            """
            SELECT id, worker_id
            FROM jobs
            WHERE status IN ('dispatched', 'running')
              AND started_at < NOW() - (timeout_secs * INTERVAL '1 second')
            FOR UPDATE SKIP LOCKED
            """)
            if not overdue:
                return
            job_ids = [j['id'] for j in overdue]
            worker_ids = [j['worker_id'] for j in overdue if j['worker_id']]

            await conn.execute(
                "UPDATE workers SET status = 'idle' "
                "WHERE id = ANY($1::uuid[]) AND status = 'busy'",
                worker_ids,
            )
            requeued = await conn.fetch(
                """
                UPDATE jobs
                SET status = 'queued', worker_id = NULL, started_at = NULL,
                    retry_count = retry_count + 1
                WHERE id = ANY($1::uuid[]) AND retry_count < max_retries
                RETURNING id
                """, job_ids)

            await conn.execute(
                """
                UPDATE jobs
                SET status = 'failed', completed_at = NOW(),
                    error = 'Timed out waiting for a result'
                WHERE id = ANY($1::uuid[]) AND retry_count >= max_retries
                """, job_ids)

        if requeued:
            logger.warning(f"Requeued {len(requeued)} timed-out jobs")