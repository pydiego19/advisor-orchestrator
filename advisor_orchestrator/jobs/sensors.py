from dagster import SkipReason, sensor


@sensor(job_name="advisor_processing_job")
def new_advisor_control_sensor(_context):
    # TODO: reemplazar por consulta real a advisor_control para nuevos registros pendientes.
    return SkipReason("Sensor starter: implementar consulta real a advisor_control")
