from __future__ import annotations

from dagster import Field, In, Nothing, Out, StringSource, op

from advisor_orchestrator.ops.common import AdvisorContext
from advisor_orchestrator.ops.stage_framework import fail_stage, finish_stage, start_stage
from advisor_orchestrator.utils.polling import poll_until_complete
from advisor_orchestrator.utils.retry import DEFAULT_RETRY_POLICY
from advisor_orchestrator.utils.validators import assert_required


@op(
    out=Out(AdvisorContext),
    retry_policy=DEFAULT_RETRY_POLICY,
    config_schema={
        "rfc": Field(StringSource),
        "tenant_id": Field(StringSource),
        "force_reprocess": Field(bool, default_value=False, is_required=False),
        "date_from": Field(str, default_value="2025-01-01", is_required=False),
        "date_to": Field(str, default_value="2026-01-01", is_required=False),
    },
)
async def validate_prerequisites(context) -> AdvisorContext:
    cfg = context.op_config
    rfc = cfg["rfc"]
    tenant_id = cfg["tenant_id"]
    assert_required(rfc, "rfc")
    assert_required(tenant_id, "tenant_id")
    payload: AdvisorContext = {
        "rfc": rfc,
        "tenant_id": tenant_id,
        "force_reprocess": cfg.get("force_reprocess", False),
        "date_from": cfg.get("date_from", "2025-01-01"),
        "date_to": cfg.get("date_to", "2026-01-01"),
    }
    await start_stage(context.resources.db, rfc, tenant_id, "validate_prerequisites", payload)
    try:
        await context.resources.notifications.notify_clickup(
            title="Advisor processing iniciado",
            body=f"RFC={rfc} tenant_id={tenant_id}",
        )
        await finish_stage(context.resources.db, rfc, "validate_prerequisites")
        return payload
    except Exception as exc:
        await fail_stage(context.resources.db, rfc, "validate_prerequisites", str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def extract_syntage(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "extract_syntage"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage, advisor_ctx)
    try:
        await context.resources.notifications.notify_clickup(
            title="Inicio extracción Syntage",
            body=f"RFC={advisor_ctx['rfc']}",
        )
        await context.resources.solidia_project.post("/extract-from-syntage", json={"rfc": advisor_ctx["rfc"]})
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage)
        return advisor_ctx
    except Exception as exc:
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def validate_syntage_data(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "validate_syntage_data"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        # TODO: reemplazar con conteos reales y validaciones por dataset
        context.log.info("Validacion SAT placeholder: sustituir por conteos reales de facturas, conceptos, pagos, balances, etc.")
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage)
        return advisor_ctx
    except Exception as exc:
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def update_advisor_control_after_syntage(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "update_advisor_control_after_syntage"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        async with context.resources.db.session() as session:
            from sqlalchemy import text
            await session.execute(text("""
                UPDATE public.advisor_control
                SET has_balance_sheet=true,
                    has_trial_balance=true,
                    has_line_items=true,
                    has_income_statement=true,
                    is_extracted_syntage=true,
                    has_general_data=true,
                    has_payments=true,
                    has_concentrations=true,
                    has_invoices=true,
                    is_processed=true
                WHERE rfc = :rfc
            """), {"rfc": advisor_ctx["rfc"]})
            await session.commit()
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage)
        return advisor_ctx
    except Exception as exc:
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def extract_bureau(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "extract_bureau"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        await context.resources.solidia_project.post("/bureau2-s3/rfc", json={"rfc": advisor_ctx["rfc"]})
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage)
        return advisor_ctx
    except Exception as exc:
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def extract_blacklists(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "extract_blacklists"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        context.log.info("Placeholder listas negras/QeQ: implementar top 10 clientes/proveedores/empleados con cache por 1 mes.")
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage)
        return advisor_ctx
    except Exception as exc:
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def execute_insurance_and_fx(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "execute_insurance_and_fx"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        await context.resources.platform.post("/v1/platform/execute", json={"rfc": advisor_ctx["rfc"]})
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage)
        return advisor_ctx
    except Exception as exc:
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def run_financial_pipeline(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "run_financial_pipeline"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        response = await context.resources.advisor_report.post(f"/pipeline/run/{advisor_ctx['rfc']}")
        financial_job_id = str(response.get("job_id", "demo-financial-job")) if isinstance(response, dict) else "demo-financial-job"
        advisor_ctx["financial_job_id"] = financial_job_id
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage, external_job_id=financial_job_id)
        return advisor_ctx
    except Exception as exc:
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def poll_financial_pipeline(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "poll_financial_pipeline"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        async def get_status(job_id: str) -> str:
            response = await context.resources.advisor_report.get(f"/pipeline/status/run/{job_id}")
            if isinstance(response, dict):
                return str(response.get("status", "SUCCESS"))
            return "SUCCESS"

        await poll_until_complete(
            get_status=get_status,
            job_id=advisor_ctx["financial_job_id"],
            interval_seconds=context.resources.config.settings.poll_interval_seconds,
            max_attempts=context.resources.config.settings.poll_max_attempts,
        )
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage)
        return advisor_ctx
    except Exception as exc:
        await context.resources.notifications.notify_user("Diego Cruz", f"Error pipeline financiero RFC={advisor_ctx['rfc']}: {exc}")
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def generate_kpis(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "generate_kpis"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        response = await context.resources.kpis_scoring.post("/generate-kpis", json={"rfc": advisor_ctx["rfc"]})
        advisor_ctx["kpis_job_id"] = str(response.get("job_id", "demo-kpis-job")) if isinstance(response, dict) else "demo-kpis-job"
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage, external_job_id=advisor_ctx["kpis_job_id"])
        return advisor_ctx
    except Exception as exc:
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def poll_kpis_status(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "poll_kpis_status"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        async def get_status(job_id: str) -> str:
            response = await context.resources.kpis_scoring.get(f"/jobs/{job_id}")
            if isinstance(response, dict):
                return str(response.get("status", "SUCCESS"))
            return "SUCCESS"

        await poll_until_complete(
            get_status=get_status,
            job_id=advisor_ctx["kpis_job_id"],
            interval_seconds=context.resources.config.settings.poll_interval_seconds,
            max_attempts=context.resources.config.settings.poll_max_attempts,
        )
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage)
        return advisor_ctx
    except Exception as exc:
        await context.resources.notifications.notify_user("Diego Cruz", f"Error generate-kpis RFC={advisor_ctx['rfc']}: {exc}")
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def run_scoring(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "run_scoring"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        models = await context.resources.kpis_scoring.get(f"/scoring-model/latest-by-tenant?tenant={advisor_ctx['tenant_id']}")
        score_ids: list[str] = []
        if isinstance(models, list):
            score_ids = [str(item.get("score_id") or item.get("id")) for item in models]
        elif isinstance(models, dict):
            raw = models.get("data") or models.get("items") or []
            score_ids = [str(item.get("score_id") or item.get("id")) for item in raw]
        if not score_ids:
            score_ids = ["demo-score-1"]
        advisor_ctx["score_ids"] = score_ids

        for score_id in score_ids:
            response = await context.resources.kpis_scoring.post(f"/score{score_id}", json={"rfc": advisor_ctx["rfc"]})
            if isinstance(response, dict) and str(response.get("label", "OK")).upper() == "ERROR":
                raise RuntimeError(f"Score {score_id} returned label=Error")

        await context.resources.kpis_scoring.post("/solidia-model/score", json={"rfc": advisor_ctx["rfc"]})
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage)
        return advisor_ctx
    except Exception as exc:
        await context.resources.notifications.notify_user("Diego Cruz", f"Error scoring RFC={advisor_ctx['rfc']}: {exc}")
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def prerun_context_targets(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "prerun_context_targets"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        response = await context.resources.advisor_report.post(
            "/pipeline/run",
            json={"rfc": advisor_ctx["rfc"], "targets": ["client_context_written", "companies_written"]},
        )
        advisor_ctx["context_job_id"] = str(response.get("job_id", "demo-context-job")) if isinstance(response, dict) else "demo-context-job"
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage, external_job_id=advisor_ctx["context_job_id"])
        return advisor_ctx
    except Exception as exc:
        await context.resources.notifications.notify_user("Juan Ortuño", f"Error prerun context RFC={advisor_ctx['rfc']}: {exc}")
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def poll_context_pipeline(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "poll_context_pipeline"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        async def get_status(job_id: str) -> str:
            response = await context.resources.advisor_report.get(f"/pipeline/status/run/{job_id}")
            if isinstance(response, dict):
                return str(response.get("status", "SUCCESS"))
            return "SUCCESS"

        await poll_until_complete(
            get_status=get_status,
            job_id=advisor_ctx["context_job_id"],
            interval_seconds=context.resources.config.settings.poll_interval_seconds,
            max_attempts=context.resources.config.settings.poll_max_attempts,
        )
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage)
        return advisor_ctx
    except Exception as exc:
        await context.resources.notifications.notify_user("Juan Ortuño", f"Error context pipeline RFC={advisor_ctx['rfc']}: {exc}")
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def run_interpreter(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "run_interpreter"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        response = await context.resources.interpreter.post(
            f"/run/{advisor_ctx['rfc']}",
            json={
                "rfc": advisor_ctx["rfc"],
                "start_date": advisor_ctx["date_from"],
                "end_date": advisor_ctx["date_to"],
                "force_reboot": False,
            },
        )
        advisor_ctx["interpreter_status"] = str(response.get("status", "SUCCESS")) if isinstance(response, dict) else "SUCCESS"
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage)
        return advisor_ctx
    except Exception as exc:
        context.log.warning("Interpreter response failed, fallback to DB check will run.")
        advisor_ctx["interpreter_status"] = "UNKNOWN"
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        return advisor_ctx


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def check_interpreter_db(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "check_interpreter_db"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        if advisor_ctx.get("interpreter_status", "").upper() in {"SUCCESS", "OK"}:
            await finish_stage(context.resources.db, advisor_ctx["rfc"], stage)
            return advisor_ctx

        async with context.resources.db.session() as session:
            from sqlalchemy import text
            result = await session.execute(text("""
                SELECT status
                FROM memoria_cliente.pipeline_runs
                WHERE rfc = :rfc
                ORDER BY start_date DESC
                LIMIT 1
            """), {"rfc": advisor_ctx["rfc"]})
            row = result.first()
            db_status = str(row[0]).upper() if row else "ERROR"
        if db_status != "SUCCESS":
            raise RuntimeError(f"Interpreter fallback DB status={db_status}")

        advisor_ctx["interpreter_status"] = db_status
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage)
        return advisor_ctx
    except Exception as exc:
        await context.resources.notifications.notify_user("Juan Ortuño", f"Error interpreter RFC={advisor_ctx['rfc']}: {exc}")
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def download_documents(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "download_documents"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        context.log.info("Placeholder descarga documental: integrar endpoints Syntage y guardado en S3/Azure.")
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage)
        return advisor_ctx
    except Exception as exc:
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(out=Out(AdvisorContext), retry_policy=DEFAULT_RETRY_POLICY)
async def finalize_processing(context, advisor_ctx: AdvisorContext) -> AdvisorContext:
    stage = "finalize_processing"
    await start_stage(context.resources.db, advisor_ctx["rfc"], advisor_ctx.get("tenant_id"), stage)
    try:
        await context.resources.platform.patch(f"/platform/update-flag?rfc={advisor_ctx['rfc']}", json={"solidia_finish": True})
        await context.resources.notifications.notify_clickup(
            title="Advisor processing finalizado",
            body=f"RFC={advisor_ctx['rfc']}",
        )
        await finish_stage(context.resources.db, advisor_ctx["rfc"], stage)
        return advisor_ctx
    except Exception as exc:
        await fail_stage(context.resources.db, advisor_ctx["rfc"], stage, str(exc))
        raise


@op(ins={"advisor_ctx": In(AdvisorContext)}, out=Out(Nothing))
def complete(_, advisor_ctx: AdvisorContext) -> None:
    return None
