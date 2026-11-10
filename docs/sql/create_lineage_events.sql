-- DDL completo de la tabla LINEAGE_EVENTS en Snowflake
-- SRS-F-A09: schema con tipos nativos de Snowflake
-- SRS-F-A06: clustering automatico por (job_name, event_date)

CREATE DATABASE IF NOT EXISTS LINEAGE;
CREATE SCHEMA IF NOT EXISTS LINEAGE.LINEAGE;

-- Tabla principal de eventos de linaje
CREATE TABLE IF NOT EXISTS LINEAGE.LINEAGE_EVENTS (
    event_id              VARCHAR(36)    NOT NULL PRIMARY KEY,
    event_time            TIMESTAMP_NTZ  NOT NULL,
    event_type            VARCHAR(20)    NOT NULL,  -- START|COMPLETE|FAIL|REPROCESS
    job_name              VARCHAR(200)   NOT NULL,
    job_namespace         VARCHAR(200)   NOT NULL,
    run_id                VARCHAR(36)    NOT NULL,
    batch_id              BIGINT         NOT NULL,
    batch_start_offsets   VARIANT,
    batch_end_offsets     VARIANT,
    input_datasets        VARIANT,
    output_datasets       VARIANT,
    column_lineage        VARIANT,
    transformations       VARIANT,
    status                VARCHAR(20)    NOT NULL,
    error_message         VARCHAR(4000),
    duration_ms           BIGINT,
    rows_dropped          VARIANT,
    processing_lag_ms     BIGINT,
    trigger_execution_ms  BIGINT,
    watermark_value       TIMESTAMP_NTZ,
    -- Columna virtual para particionado eficiente
    event_date            DATE           NOT NULL AS (event_time::DATE)
);

-- SRS-F-A06: clustering automatico para rendimiento de consultas de diagnostico
ALTER TABLE LINEAGE.LINEAGE_EVENTS
CLUSTER BY (job_name, event_date);

-- ── Vistas analiticas (SRS-F-A11) ───────────────────────────────────────────────

-- V1: Estado actual de cada pipeline (ultimas 24h)
CREATE OR REPLACE VIEW LINEAGE.V_PIPELINE_HEALTH AS
SELECT
    job_name,
    MAX(batch_id)                                               AS last_batch_id,
    MAX(event_time)                                             AS last_batch_time,
    MAX_BY(status, event_time)                                  AS last_batch_status,
    ROUND(AVG(duration_ms) / 1000.0, 1)                        AS avg_duration_s,
    ROUND(PERCENTILE_CONT(0.95)
          WITHIN GROUP (ORDER BY duration_ms) / 1000.0, 1)     AS p95_duration_s,
    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END)         AS failures_24h,
    COUNT(*)                                                    AS total_batches_24h
FROM LINEAGE.LINEAGE_EVENTS
WHERE event_time >= DATEADD(hour, -24, CURRENT_TIMESTAMP())
GROUP BY job_name;

-- V2: Resumen diario de descartes por causa y pipeline
CREATE OR REPLACE VIEW LINEAGE.V_DAILY_QUALITY_SUMMARY AS
SELECT
    event_date,
    job_name,
    COUNT(*)                                       AS num_batches,
    SUM(rows_dropped:watermark::INTEGER)           AS watermark_drops,
    SUM(rows_dropped:schema_error::INTEGER)        AS schema_drops,
    SUM(rows_dropped:null_key::INTEGER)            AS null_key_drops,
    SUM(rows_dropped:dedup::INTEGER)               AS dedup_drops
FROM LINEAGE.LINEAGE_EVENTS
GROUP BY event_date, job_name
ORDER BY event_date DESC, job_name;

-- V3: Batches fallidos en los ultimos 7 dias
CREATE OR REPLACE VIEW LINEAGE.V_FAILED_BATCHES_7D AS
SELECT
    job_name,
    batch_id,
    event_time,
    error_message,
    duration_ms,
    processing_lag_ms
FROM LINEAGE.LINEAGE_EVENTS
WHERE status = 'FAILED'
  AND event_time >= DATEADD(day, -7, CURRENT_TIMESTAMP())
ORDER BY event_time DESC;

-- V4: Impacto del watermark por pipeline (ultimos 30 dias)
CREATE OR REPLACE VIEW LINEAGE.V_WATERMARK_IMPACT AS
SELECT
    job_name,
    event_date,
    SUM(rows_dropped:watermark::INTEGER)           AS watermark_drops,
    SUM(f.value:num_rows_read::INTEGER)            AS total_reads,
    ROUND(
        SUM(rows_dropped:watermark::INTEGER) /
        NULLIF(SUM(f.value:num_rows_read::INTEGER), 0) * 100, 3
    )                                              AS watermark_drop_pct
FROM LINEAGE.LINEAGE_EVENTS,
     LATERAL FLATTEN(input: INPUT_DATASETS) AS f
WHERE event_time >= DATEADD(day, -30, CURRENT_TIMESTAMP())
GROUP BY job_name, event_date
ORDER BY event_date DESC, watermark_drop_pct DESC;

-- ── Control de acceso RBAC (SRS-F-A09) ──────────────────────────────────────────

-- Rol para ingenieros de datos: acceso completo a tablas y vistas
CREATE ROLE IF NOT EXISTS DATA_ENGINEER;
GRANT USAGE ON DATABASE LINEAGE TO ROLE DATA_ENGINEER;
GRANT USAGE ON SCHEMA LINEAGE.LINEAGE TO ROLE DATA_ENGINEER;
GRANT SELECT ON ALL TABLES IN SCHEMA LINEAGE.LINEAGE TO ROLE DATA_ENGINEER;
GRANT SELECT ON ALL VIEWS IN SCHEMA LINEAGE.LINEAGE TO ROLE DATA_ENGINEER;

-- Rol para analistas: acceso solo a vistas (no a tablas raw)
CREATE ROLE IF NOT EXISTS DATA_ANALYST;
GRANT USAGE ON DATABASE LINEAGE TO ROLE DATA_ANALYST;
GRANT USAGE ON SCHEMA LINEAGE.LINEAGE TO ROLE DATA_ANALYST;
GRANT SELECT ON ALL VIEWS IN SCHEMA LINEAGE.LINEAGE TO ROLE DATA_ANALYST;

-- Rol para Snowpipe: solo insercion en la tabla LINEAGE_EVENTS
CREATE ROLE IF NOT EXISTS SNOWPIPE_LOADER;
GRANT USAGE ON DATABASE LINEAGE TO ROLE SNOWPIPE_LOADER;
GRANT USAGE ON SCHEMA LINEAGE.LINEAGE TO ROLE SNOWPIPE_LOADER;
GRANT INSERT ON TABLE LINEAGE.LINEAGE_EVENTS TO ROLE SNOWPIPE_LOADER;
-- Deny explicito de SELECT para el rol de carga (principio de minimo privilegio)
REVOKE SELECT ON TABLE LINEAGE.LINEAGE_EVENTS FROM ROLE SNOWPIPE_LOADER;

-- ── Configuracion de Snowpipe (SRS-F-A01) ───────────────────────────────────────
CREATE PIPE IF NOT EXISTS LINEAGE.LINEAGE_EVENTS_PIPE
    AUTO_INGEST = TRUE
AS
COPY INTO LINEAGE.LINEAGE_EVENTS (
    event_id, event_time, event_type, job_name, job_namespace, run_id,
    batch_id, batch_start_offsets, batch_end_offsets, input_datasets,
    output_datasets, column_lineage, transformations, status,
    error_message, duration_ms, rows_dropped, processing_lag_ms,
    trigger_execution_ms, watermark_value
)
FROM (
    SELECT
        $1:event_id::VARCHAR(36),
        $1:event_time::TIMESTAMP_NTZ,
        $1:event_type::VARCHAR(20),
        $1:job_name::VARCHAR(200),
        $1:job_namespace::VARCHAR(200),
        $1:run_id::VARCHAR(36),
        $1:batch_id::BIGINT,
        PARSE_JSON($1:batch_start_offsets),
        PARSE_JSON($1:batch_end_offsets),
        PARSE_JSON($1:input_datasets),
        PARSE_JSON($1:output_datasets),
        PARSE_JSON($1:column_lineage),
        PARSE_JSON($1:transformations),
        $1:status::VARCHAR(20),
        $1:error_message::VARCHAR(4000),
        $1:duration_ms::BIGINT,
        PARSE_JSON($1:rows_dropped),
        $1:processing_lag_ms::BIGINT,
        $1:trigger_execution_ms::BIGINT,
        $1:watermark_value::TIMESTAMP_NTZ
    FROM @LINEAGE.S3_LINEAGE_STAGE
)
FILE_FORMAT = (TYPE = 'JSON');
