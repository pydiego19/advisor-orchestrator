from dagster import Definitions

from advisor_orchestrator.jobs.advisor_job import advisor_processing_job
from advisor_orchestrator.jobs.schedules import manual_pending_advisors_schedule
from advisor_orchestrator.jobs.sensors import new_advisor_control_sensor
from advisor_orchestrator.resources.config import AppConfigResource
from advisor_orchestrator.resources.db import db_resource
from advisor_orchestrator.resources.http import (
    advisor_report_api_resource,
    clickup_api_resource,
    interpreter_api_resource,
    kpis_scoring_api_resource,
    platform_api_resource,
    solidia_project_api_resource,
)
from advisor_orchestrator.resources.notifications import notification_resource


defs = Definitions(
    jobs=[advisor_processing_job],
    schedules=[manual_pending_advisors_schedule],
    sensors=[new_advisor_control_sensor],
    resources={
        "config": AppConfigResource(),
        "db": db_resource,
        "platform": platform_api_resource,
        "solidia_project": solidia_project_api_resource,
        "advisor_report": advisor_report_api_resource,
        "kpis_scoring": kpis_scoring_api_resource,
        "interpreter": interpreter_api_resource,
        "clickup": clickup_api_resource,
        "notifications": notification_resource,
    },
)
