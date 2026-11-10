# ADR-0004: Delta Lake sobre Apache Iceberg

**Estado:** Accepted

## Contexto
El formato de tabla del Data Lake determina las garantias transaccionales disponibles y el soporte de time travel para correlacion con el linaje.

## Alternativas evaluadas
- Apache Iceberg: estandar de facto en 2025, mejor portabilidad entre engines.
- Apache Hudi: especializado en upserts frecuentes, ecosistema menos maduro en Databricks.
- Delta Lake (elegida): integracion nativa con StreamingQueryProgress (expone delta_version).

## Decisión
Delta Lake en todas las capas del Data Lake (Bronze, Silver, Gold).

## Razón determinante
StreamingQueryProgress expone delta_version producida por cada micro-batch:
  SELECT * FROM silver.orders VERSION AS OF 142
  Recupera exactamente lo que escribio el batch con delta_version=142.

## Consecuencias
- OK: Correlacion exacta LineageEvent <-> version Delta <-> contenido tabla.
- OK: Change Data Feed para auditoria de cambios a nivel de fila.
- NO: Menor portabilidad que Iceberg entre engines no-Spark.

## Criterio de reversibilidad: Media
## Señal de obsolescencia: Disponibilidad de snapshot_id de Iceberg en StreamingQueryProgress.
