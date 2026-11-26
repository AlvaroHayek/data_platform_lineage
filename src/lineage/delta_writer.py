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
        spark = SparkSession.builder.getOrCreate()

        input_rows = sum(
            d.num_rows_read for d in (event.input_datasets or [])
            if d.num_rows_read
        )

        row = [{
            "event_id": event.event_id,
            "job_name": event.job_name,
            "run_id": event.run_id,
            "batch_id": event.batch_id,
            "status": event.status,
            "error_message": event.error_message,
            "input_rows": input_rows,
            "output_rows": event.output_datasets[0].num_rows_written
                if event.output_datasets else 0,
            "duration_ms": event.duration_ms,
            "watermark_value": event.watermark_value,
            "processing_lag_ms": event.processing_lag_ms,
            "environment": event.job_namespace.split("/")[0] if event.job_namespace else None,
            "emitted_at": datetime.now(timezone.utc),
        }]

        df = spark.createDataFrame(row)
        df.write.format("delta").mode("append").saveAsTable(self.table)

        logger.info(f"LineageEvent escrito en {self.table}: batch_id={event.batch_id}")
        return self.table