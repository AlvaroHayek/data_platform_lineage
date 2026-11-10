# ADR-0005: S3 con ficheros JSON como lineage store

**Estado:** Accepted

## Contexto
El lineage store determina el coste de almacenamiento, la latencia de escritura del LineageEmitter y las capacidades de consulta para el diagnostico.

## Alternativas evaluadas
- Amazon RDS (PostgreSQL): SQL estandar, pero coste fijo 30-50$/mes.
- Amazon DynamoDB: latencia ms, sin coste fijo, pero consultas analiticas costosas.
- Apache Cassandra: alta disponibilidad, pero cluster adicional (viola Principio 10).
- S3 + JSON (elegida): sin infraestructura adicional, coste ~7$/año para 10 pipelines.

## Decisión
S3 con ficheros JSON individuales por micro-batch, particionados por job_name/yyyy/MM/dd/.

## Estructura de particionado
  s3://lineage-store/
  bronze_orders/2024/01/15/batch_000001_<uuid>.json (~4 KB)
  silver_orders/2024/01/15/...

## Compactacion
Tarea diaria: 1.440 ficheros JSON -> 1 fichero Parquet por job (~70% reduccion de tamano).

## Consecuencias
- OK: Sin infraestructura adicional. Coste ~7$/año para 10 pipelines.
- OK: Consultable con Athena, cargado a Snowflake via Snowpipe.
- NO: Latencia de disponibilidad en Athena: segundos (vs ms de RDS/DynamoDB).

## Criterio de reversibilidad: Alta (S3Writer es intercambiable).
## Señal de obsolescencia: Tiempo de consulta Athena > 30s con particionado actual.
