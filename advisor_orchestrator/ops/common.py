from __future__ import annotations

from typing import TypedDict


class AdvisorContext(TypedDict, total=False):
    rfc: str
    tenant_id: str
    force_reprocess: bool
    date_from: str
    date_to: str
    financial_job_id: str
    kpis_job_id: str
    score_ids: list[str]
    context_job_id: str
    interpreter_status: str
