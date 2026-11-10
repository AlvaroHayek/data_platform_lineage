# ADR-0003: CloudWatch como plataforma de observabilidad

**Estado:** Accepted

## Contexto
La plataforma de observabilidad determina donde se almacenan las metricas, como se correlacionan con el linaje y el coste operativo incremental.

## Alternativas evaluadas
- Datadog + Metaplane: deteccion de anomalias ML, pero coste 2.500-4.000$/mes y dependencia SaaS.
- Prometheus + Grafana: open source, pero requiere cluster Prometheus separado (viola Principio 10).
- Amazon CloudWatch (elegida): nativo AWS, sin infraestructura adicional, integrado con IAM y VPC Endpoints.

## Decisión
Amazon CloudWatch con metricas custom, Log Groups, Alarms y Dashboards configurados via Terraform.

## Limitacion descubierta en implementacion
Incluir batch_id en todas las metricas generaria alta cardinalidad prohibitiva. Solucion: batch_id solo en 6 metricas de estado y calidad (RF-O02).

## Consecuencias
- OK: Sin infraestructura adicional ni coste fijo.
- OK: Coste estimado ~37$/mes para 10 pipelines.
- NO: Sin deteccion de anomalias ML automatica (umbrales fijos).

## Criterio de reversibilidad: Alta (CloudWatchPublisher es intercambiable).
## Señal de obsolescencia: Integracion de observabilidad ML nativa en Databricks Runtime.
