from dagster import DefaultScheduleStatus, RunRequest, ScheduleDefinition


manual_pending_advisors_schedule = ScheduleDefinition(
    job_name="advisor_processing_job",
    cron_schedule="0 */6 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    run_config={
        "ops": {
            "validate_prerequisites": {
                "config": {
                    "rfc": "DEMO123456ABC",
                    "tenant_id": "tenant-demo",
                    "force_reprocess": False,
                    "date_from": "2025-01-01",
                    "date_to": "2026-01-01",
                }
            }
        }
    },
)
