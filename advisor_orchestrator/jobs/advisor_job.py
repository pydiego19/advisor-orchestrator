from dagster import job

from advisor_orchestrator.graphs.advisor_graph import advisor_processing_graph


advisor_processing_job = advisor_processing_graph.to_job(
    name="advisor_processing_job",
    description="Pipeline principal para automatizar el procesamiento de advisors.",
)
