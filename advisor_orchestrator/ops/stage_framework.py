from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import text


async def start_stage(db_resource, rfc: str, tenant_id: str | None, stage: str, payload: dict[str, Any] | None = None) -> None:
    async with db_resource.session() as session:
        await session.execute(
            text(
                """
                INSERT INTO public.advisor_process_runs
                (run_id, rfc, tenant_id, stage, status, started_at, payload, created_at)
                VALUES (gen_random_uuid(), :rfc, :tenant_id, :stage, 'RUNNING', :started_at, CAST(:payload AS jsonb), :created_at)
                """
            ),
            {
                "rfc": rfc,
                "tenant_id": tenant_id,
                "stage": stage,
                "started_at": datetime.utcnow(),
                "created_at": datetime.utcnow(),
                "payload": __import__("json").dumps(payload) if payload else None,
            },
        )
        await session.commit()


async def finish_stage(db_resource, rfc: str, stage: str, external_job_id: str | None = None) -> None:
    async with db_resource.session() as session:
        await session.execute(
            text(
                """
                UPDATE public.advisor_process_runs
                SET status = 'SUCCESS', finished_at = :finished_at, external_job_id = COALESCE(:external_job_id, external_job_id)
                WHERE id = (
                    SELECT id FROM public.advisor_process_runs
                    WHERE rfc = :rfc AND stage = :stage AND status = 'RUNNING'
                    ORDER BY started_at DESC
                    LIMIT 1
                )
                """
            ),
            {
                "rfc": rfc,
                "stage": stage,
                "finished_at": datetime.utcnow(),
                "external_job_id": external_job_id,
            },
        )
        await session.commit()


async def fail_stage(db_resource, rfc: str, stage: str, error_message: str) -> None:
    async with db_resource.session() as session:
        await session.execute(
            text(
                """
                UPDATE public.advisor_process_runs
                SET status = 'ERROR', finished_at = :finished_at, error_message = :error_message
                WHERE id = (
                    SELECT id FROM public.advisor_process_runs
                    WHERE rfc = :rfc AND stage = :stage AND status = 'RUNNING'
                    ORDER BY started_at DESC
                    LIMIT 1
                )
                """
            ),
            {
                "rfc": rfc,
                "stage": stage,
                "finished_at": datetime.utcnow(),
                "error_message": error_message,
            },
        )
        await session.commit()
