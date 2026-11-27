"""
DeltaLineageWriter — escribe LineageEvents en una tabla Delta de Unity Catalog.
Reemplaza a S3LineageWriter en entornos donde boto3 no tiene acceso a S3.
"""
import logging
from datetime import datetime, timezone
from .models import LineageEvent

logger = logging.getLogger(__name__)


class DeltaLineageWriter:
    """
    Escribe LineageEvents en workspace.lineage.events (tabla Delta).
    Accesible desde Databricks serverless sin credenciales AWS.
    """

    def __init__(self, table: str = "workspace.lineage.events"):
        self.table = table

    def write(self, event: LineageEvent) -> str:
        from pyspark.sql import SparkSession
        from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType

        spark = SparkSession.builder.getOrCreate()

        schema = StructType(
            [
                StructField("event_id", StringType(), True),
                StructField("job_name", StringType(), True),
                StructField("run_id", StringType(), True),
                StructField("batch_id", LongType(), True),
                StructField("status", StringType(), True),
                StructField("error_message", StringType(), True),
                StructField("input_rows", LongType(), True),
                StructField("output_rows", LongType(), True),
                StructField("duration_ms", LongType(), True),
                StructField("watermark_value", StringType(), True),
                StructField("processing_lag_ms", LongType(), True),
                StructField("environment", StringType(), True),
                StructField("emitted_at", TimestampType(), True),
            ]
        )

        input_rows = sum(d.num_rows_read for d in (event.input_datasets or []) if d.num_rows_read)

        row = [
            (
                str(event.event_id),
                str(event.job_name),
                str(event.run_id),
                int(event.batch_id),
                str(event.status),
                str(event.error_message) if event.error_message else None,
                int(input_rows),
                int(event.output_datasets[0].num_rows_written) if event.output_datasets else 0,
                int(event.duration_ms) if event.duration_ms else 0,
                str(event.watermark_value) if event.watermark_value else None,
                int(event.processing_lag_ms) if event.processing_lag_ms else 0,
                event.job_namespace.split("/")[0] if event.job_namespace else None,
                datetime.now(timezone.utc),
            )
        ]

        df = spark.createDataFrame(row, schema=schema)
        df.write.format("delta").mode("append").saveAsTable(self.table)

        logger.info(f"LineageEvent escrito en {self.table}: batch_id={event.batch_id}")
        return self.table
