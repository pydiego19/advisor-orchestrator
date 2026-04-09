# Advisor Orchestrator Starter

Proyecto base en **Dagster** para automatizar el flujo de `Procesamiento Advisors`.

## Qué incluye

- Estructura modular por jobs, graphs, ops, resources y utils
- `advisor_process_runs` como tracking operativo
- framework común de etapas
- polling reutilizable para servicios externos
- schedules y sensor base
- clientes HTTP async listos para integrar endpoints reales
- configuración por variables de entorno

## Requisitos

- Python 3.11+
- Postgres accesible

## Instalación

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -e .
cp .env.example .env
```

## Variables de entorno

Ver `.env.example`.

## Ejecutar Dagster local

```bash
dagster dev -m advisor_orchestrator.definitions
```

UI:

- http://127.0.0.1:3000

## Ejecutar job manualmente

En la UI de Dagster corre `advisor_processing_job` con config tipo:

```yaml
ops:
  validate_prerequisites:
    config:
      rfc: "CPE110614IGA"
      tenant_id: "tenant-demo"
      force_reprocess: false
      date_from: "2025-01-01"
      date_to: "2026-01-01"
```

## Crear tabla tracking

```sql
CREATE TABLE IF NOT EXISTS public.advisor_process_runs (
    id BIGSERIAL PRIMARY KEY,
    run_id UUID NOT NULL,
    rfc TEXT NOT NULL,
    tenant_id TEXT,
    stage TEXT NOT NULL,
    status TEXT NOT NULL,
    started_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMP WITHOUT TIME ZONE,
    external_job_id TEXT,
    error_message TEXT,
    payload JSONB,
    created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS ix_advisor_process_runs_rfc_stage
    ON public.advisor_process_runs (rfc, stage, status);
```

## Siguiente paso

- Reemplazar URLs mock por endpoints reales
- Conectar ORM/modelos reales de tu esquema `platform`, `public` y `memoria_cliente`
- Añadir validaciones de negocio por etapa
