# Data Platform Lineage

![CI/CD](https://github.com/AlvaroHayek/data_platform_lineage/actions/workflows/ci.yml/badge.svg)
![Python](https://img.shields.io/badge/python-3.10-blue)
![Databricks](https://img.shields.io/badge/Databricks-Asset%20Bundles-orange)
![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20CloudWatch-yellow)

Plataforma de **observabilidad y linaje de datos en tiempo real** con arquitectura medallion (Bronze/Silver/Gold) sobre AWS S3 y Databricks. Implementa trazabilidad automática de cada micro-batch de Spark Structured Streaming mediante el patrón Observer (`StreamingQueryListener`).

## Arquitectura

```
Raw Data      →   Bronze (Delta)   →   Silver (Delta)   →   Gold (Delta)
(S3 JSON)         append-only          dedup + cast          revenue agg
                       |                    |                    |
                       └────────────────────┴────────────────────┘
                                            |
                               StreamingQueryListener
                                (Observer Pattern)
                                            |
                   ┌────────────────────────┼────────────────────┐
                   │                        │                    │
            Delta Table             CloudWatch Metrics      S3 Lineage
         workspace.lineage.events    (batch_duration_ms)      Store
```

## Tech Stack

| Tecnología | Uso |
|---|---|
| Apache Spark (Structured Streaming) | Procesamiento de datos en tiempo real |
| Delta Lake | Almacenamiento ACID con time travel |
| AWS S3 | Data lake (Bronze/Silver/Gold) |
| AWS CloudWatch | Métricas de observabilidad |
| Databricks Asset Bundles | Despliegue declarativo de jobs |
| Unity Catalog | Gobernanza de datos y external locations |
| GitHub Actions | CI/CD con 4 etapas |
| Poetry | Gestión de dependencias |

## Features

- **Lineage automático**: cada micro-batch genera un `LineageEvent` con filas leídas, escritas, eliminadas por watermark/dedup/schema y duración
- **Circuit breaker**: el emitter tiene reintentos con backoff exponencial y circuit breaker para fallos de S3
- **Watermarks y deduplicación**: el job Silver aplica watermark por `event_time` y deduplica por `order_id`
- **Validación de schema**: cada `LineageEvent` se valida contra un JSON Schema (Draft 7)
- **SLA monitoring**: smoke tests verifican p95 de duración < 90s y batch_status = 0
- **Canary deployment**: el deploy a prod dirige el 10% del tráfico durante 600s antes de promover al 100%
- **Cobertura mínima del 80%**: verificada en cada merge con pytest-cov

## Estructura del Repositorio

```
data_platform_lineage/
├── src/
│   ├── jobs/
│   │   ├── bronze_job.py          # Ingesta raw JSON → Delta Bronze
│   │   ├── silver_job.py          # Transformaciones y dedup → Delta Silver
│   │   └── gold_job.py            # Agregaciones → Delta Gold
│   ├── lineage/
│   │   ├── emitter.py             # StreamingQueryListener (Observer)
│   │   ├── models.py              # LineageEvent dataclass
│   │   ├── delta_writer.py        # Escritura en workspace.lineage.events
│   │   ├── s3_writer.py           # Escritura de LineageEvents en S3
│   │   └── cloudwatch.py          # Publicación de métricas a CloudWatch
│   └── observability/
│       └── alarms.py              # CloudWatch Alarms (RF-O07, RF-O10)
├── tests/
│   ├── unit/                      # Tests unitarios con mocks
│   ├── integration/               # Tests con AWS real (deploy-dev)
│   └── smoke/                     # Verificación de SLAs (deploy-pre)
├── scripts/
│   ├── canary_deploy.py           # Canary deployment 10% → 100%
│   └── verify_canary_metrics.py   # Verificación de métricas en prod
├── docs/schemas/
│   └── lineage_event_schema.json  # JSON Schema del LineageEvent
├── databricks.yml                 # Asset Bundle (dev/pre/prod targets)
└── .github/workflows/ci.yml       # Pipeline CI/CD 4 etapas
```

## Ejecución Local (Tests Unitarios)

```bash
git clone https://github.com/AlvaroHayek/data_platform_lineage.git
cd data_platform_lineage
pip install poetry==1.7.1
poetry install --with dev
poetry run pytest tests/unit/ --cov=src --cov-fail-under=80
```

## Despliegue en Databricks

**1. Configura las credenciales AWS en Databricks Secrets:**

```bash
databricks secrets create-scope aws
databricks secrets put-secret aws access_key_id --string-value <tu_key>
databricks secrets put-secret aws secret_access_key --string-value <tu_secret>
```

**2. Sustituye el placeholder del account ID:**

```bash
sed -i 's/<AWS_ACCOUNT_ID>/TU_ACCOUNT_ID/g' databricks.yml
```

**3. Despliega y ejecuta:**

```bash
databricks bundle deploy --target dev
databricks bundle run bronze_orders --target dev
databricks bundle run silver_commerce_orders --target dev
databricks bundle run gold_commerce_revenue_hourly --target dev
```

**4. Consulta el linaje generado:**

```sql
SELECT job_name, batch_id, status, rows_read, rows_written, batch_duration_ms
FROM workspace.lineage.events
ORDER BY created_at DESC
LIMIT 20;
```

## CI/CD Pipeline

```
push a cualquier rama → CI (lint + tests + cobertura 80%)
                              |
              ┌───────────────┼──────────────────┐
              ▼               ▼                  ▼
         (develop)      (release/*)           (main)
        deploy-dev       deploy-pre          deploy-prod
     + integration    + smoke tests       + canary 10%/600s
         tests           30 min            → 100% si OK
```

## Autor

Desarrollado como Trabajo de Fin de Máster — Big Data, Universidad Europea de Valencia.
