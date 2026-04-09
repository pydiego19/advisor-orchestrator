from dagster import graph

from advisor_orchestrator.ops.pipeline_ops import (
    check_interpreter_db,
    complete,
    download_documents,
    execute_insurance_and_fx,
    extract_blacklists,
    extract_bureau,
    extract_syntage,
    finalize_processing,
    generate_kpis,
    poll_context_pipeline,
    poll_financial_pipeline,
    poll_kpis_status,
    prerun_context_targets,
    run_financial_pipeline,
    run_interpreter,
    run_scoring,
    update_advisor_control_after_syntage,
    validate_prerequisites,
    validate_syntage_data,
)


@graph
def advisor_processing_graph():
    advisor_ctx = validate_prerequisites()
    advisor_ctx = extract_syntage(advisor_ctx)
    advisor_ctx = validate_syntage_data(advisor_ctx)
    advisor_ctx = update_advisor_control_after_syntage(advisor_ctx)
    advisor_ctx = extract_bureau(advisor_ctx)
    advisor_ctx = extract_blacklists(advisor_ctx)
    advisor_ctx = execute_insurance_and_fx(advisor_ctx)
    advisor_ctx = run_financial_pipeline(advisor_ctx)
    advisor_ctx = poll_financial_pipeline(advisor_ctx)
    advisor_ctx = generate_kpis(advisor_ctx)
    advisor_ctx = poll_kpis_status(advisor_ctx)
    advisor_ctx = run_scoring(advisor_ctx)
    advisor_ctx = prerun_context_targets(advisor_ctx)
    advisor_ctx = poll_context_pipeline(advisor_ctx)
    advisor_ctx = run_interpreter(advisor_ctx)
    advisor_ctx = check_interpreter_db(advisor_ctx)
    advisor_ctx = download_documents(advisor_ctx)
    advisor_ctx = finalize_processing(advisor_ctx)
    complete(advisor_ctx)
