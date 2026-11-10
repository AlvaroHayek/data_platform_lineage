# ADR-0002: Linaje a nivel de micro-batch como unidad de granularidad

**Estado:** Accepted

## Contexto
La granularidad del linaje determina el volumen del lineage store, el overhead del LineageEmitter y el nivel de detalle disponible para el diagnóstico.

## Alternativas evaluadas
- Nivel de sistema: insuficiente para diagnóstico operacional.
- Nivel de job: equivalente al linaje estático actual del mercado.
- Nivel de micro-batch (elegida): un LineageEvent por trigger.
- Nivel de instancia: 17 TB/dia para 10 pipelines (303.000x el volumen de micro-batch).

## Decisión
Un LineageEvent por ejecución del trigger de cada job de Spark Structured Streaming.

## Calculo de volumen
- Micro-batch: 1.440 eventos/dia x 4KB = 5,6 MB/dia/pipeline x 10 = 56 MB/dia = ~7$/año
- Instancia: 50.000 rec/s x 86.400s x 4KB = 17TB/dia = inasumible

## Consecuencias
- OK: Coste de almacenamiento minimo (~7$/año para 10 pipelines).
- NO: No permite rastrear un registro individual de extremo a extremo.
- Trabajo futuro: linaje de instancia documentado en seccion 6.5.2.

## Criterio de reversibilidad: Baja
## Señal de obsolescencia: Precio de S3 < 0,001$/GB o compresion > 99,9%.
