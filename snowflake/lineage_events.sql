-- ============================================================
-- Snowflake DDL: Tabla LINEAGE_EVENTS
-- Plataforma de observabilidad y linaje de datos en tiempo real
-- ============================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;

-- Base de datos y esquema
CREATE DATABASE IF NOT EXISTS LINEAGE_DB;
CREATE SCHEMA IF NOT EXISTS LINEAGE_DB.LINEAGE;

USE DATABASE LINEAGE_DB;
USE SCHEMA LINEAGE;

-- Tabla principal de eventos de linaje
CREATE TABLE IF NOT EXISTS LINEAGE_EVENTS (
    -- Identificadores
    event_id        VARCHAR(36)     NOT NULL,
    batch_id        VARCHAR(36)     NOT NULL,
    job_name        VARCHAR(255)    NOT NULL,
    run_id          VARCHAR(36),

    -- Temporalidad
    event_time      TIMESTAMP_NTZ   NOT NULL,
    ingested_at     TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP(),

    -- Estado
    status          VARCHAR(20)     NOT NULL,  -- STARTED, RUNNING, COMPLETED, FAILED

    -- Métricas de procesamiento
    input_rows      NUMBER(18,0),
    output_rows     NUMBER(18,0),
    duration_ms     NUMBER(18,0),

    -- Linaje (origen y destino)
    input_dataset   VARCHAR(500),
    output_dataset  VARCHAR(500),
    input_format    VARCHAR(50),
    output_format   VARCHAR(50),

    -- Calidad de datos
    null_ratio      FLOAT,
    duplicate_ratio FLOAT,
    schema_drift    BOOLEAN DEFAULT FALSE,

    -- Contexto Spark
    spark_app_id    VARCHAR(255),
    spark_version   VARCHAR(50),
    cluster_id      VARCHAR(255),

    -- Raw event (para auditoría)
    raw_event       VARIANT,

    CONSTRAINT pk_lineage_events PRIMARY KEY (event_id)
);
USE SCHEMA LINEAGE;
DROP STAGE S3_LINEAGE_STAGE;
CREATE STAGE IF NOT EXISTS LINEAGE_DB.LINEAGE.S3_LINEAGE_STAGE
    URL = 's3://lineage-store-428708742053/events/'
    CREDENTIALS = (AWS_ROLE = 'arn:aws:iam::428708742053:role/snowflake-lineage-role')
    FILE_FORMAT = (TYPE = 'JSON' STRIP_OUTER_ARRAY = TRUE);

SELECT SYSTEM$GET_SNOWFLAKE_PLATFORM_INFO();

-- Índices para consultas frecuentes
CREATE INDEX IF NOT EXISTS idx_batch_id    ON LINEAGE_EVENTS (batch_id);
CREATE INDEX IF NOT EXISTS idx_job_name    ON LINEAGE_EVENTS (job_name);
CREATE INDEX IF NOT EXISTS idx_event_time  ON LINEAGE_EVENTS (event_time);
CREATE INDEX IF NOT EXISTS idx_status      ON LINEAGE_EVENTS (status);

-- Stage S3 para Snowpipe
CREATE STAGE IF NOT EXISTS LINEAGE_DB.LINEAGE.S3_LINEAGE_STAGE
    URL = 's3://lineage-store-428708742053-eu-west-1/events/'
    CREDENTIALS = (AWS_ROLE = 'arn:aws:iam::428708742053:role/snowflake-lineage-role')
    FILE_FORMAT = (TYPE = 'JSON' STRIP_OUTER_ARRAY = TRUE);

-- Pipe para ingesta automática (Snowpipe)
CREATE PIPE IF NOT EXISTS LINEAGE_DB.LINEAGE.LINEAGE_PIPE
    AUTO_INGEST = TRUE
AS
COPY INTO LINEAGE_EVENTS (
    event_id, batch_id, job_name, run_id,
    event_time, status,
    input_rows, output_rows, duration_ms,
    input_dataset, output_dataset,
    input_format, output_format,
    null_ratio, duplicate_ratio, schema_drift,
    spark_app_id, spark_version, cluster_id,
    raw_event
)
FROM (
    SELECT
        $1:event_id::VARCHAR,
        $1:batch_id::VARCHAR,
        $1:job_name::VARCHAR,
        $1:run_id::VARCHAR,
        $1:event_time::TIMESTAMP_NTZ,
        $1:status::VARCHAR,
        $1:input_rows::NUMBER,
        $1:output_rows::NUMBER,
        $1:duration_ms::NUMBER,
        $1:input_dataset::VARCHAR,
        $1:output_dataset::VARCHAR,
        $1:input_format::VARCHAR,
        $1:output_format::VARCHAR,
        $1:null_ratio::FLOAT,
        $1:duplicate_ratio::FLOAT,
        $1:schema_drift::BOOLEAN,
        $1:spark_app_id::VARCHAR,
        $1:spark_version::VARCHAR,
        $1:cluster_id::VARCHAR,
        $1
    FROM @S3_LINEAGE_STAGE
)
FILE_FORMAT = (TYPE = 'JSON');

-- Verificar
SHOW PIPES;
SELECT SYSTEM$PIPE_STATUS('LINEAGE_PIPE');