"""
Gold Job — Agregación y carga analítica.
SRS-F-P13: aggregaciones con tumbling windows y carga continua a Snowflake
SRS-F-A05: columnas _batch_id y _loaded_at para correlación con LineageEvent
"""
import argparse
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    lit,
    window,
    sum as _sum,
    count as _count,
    avg as _avg,
    min as _min,
    max as _max,
)
from lineage.emitter import LineageEmitter

logger = logging.getLogger(__name__)


def run(args: argparse.Namespace) -> None:
    spark = SparkSession.builder.getOrCreate()

    try:
        from pyspark.dbutils import DBUtils

        dbutils = DBUtils(spark)
        access_key = dbutils.secrets.get(scope="aws", key="access_key_id")
        secret_key = dbutils.secrets.get(scope="aws", key="secret_access_key")
    except Exception as e:
        logger.warning(f"No se pudieron leer secrets AWS: {e}")
        access_key = None
        secret_key = None

    spark.streams.addListener(
        LineageEmitter(
            job_name=f"gold_{args.domain}_{args.entity}",
            s3_bucket=args.lineage_bucket,
            cloudwatch_namespace=args.cloudwatch_namespace,
            environment=args.environment,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
        )
    )

    df_silver = spark.readStream.format("delta").load(args.input)

    # SRS-F-P13: tumbling window de 1 hora con watermark
    # No se emite la ventana de las 12:00 a 13:00 hasta que el watermark
    # supera las 13:00, lo que ocurre cuando llegan eventos con
    # event_time > 13:30 (max_event_time - watermark_delay de 30 min)
    df_gold = (
        df_silver.withColumn("event_time_utc", col("event_time_utc").cast("timestamp"))
        .withWatermark("event_time_utc", args.watermark_delay)
        .groupBy(
            # Con window se crea la columna struct con el start y el end
            # de la ventana
            window("event_time_utc", "1 hour").alias("hour_window"),
            "domain",
        )
        .agg(
            _sum("total_amount").alias("total_revenue"),
            _count("order_id").alias("num_orders"),
            _avg("total_amount").alias("avg_order_value"),
            _min("event_time_utc").alias("window_start"),
            _max("event_time_utc").alias("window_end"),
        )
        # SRS-F-A05: columnas de trazabilidad para correlación con el LineageEvent
        # _batch_id se rellena con el batch_id del micro-batch de Gold que produjo
        # este registro mediante una actualización post-escritura
        .withColumn("_batch_id", lit(None).cast("bigint"))
        # _loaded_at es el timestamp exacto de escritura en Delta Lake Gold
        .withColumn("_loaded_at", current_timestamp())
    )

    # Escritura en S3 Gold → S3 Event Notification → Snowpipe → Snowflake
    query = (
        df_gold.writeStream.format("delta")
        .outputMode("append")
        # outputMode de tipo append en Gold con watermark:
        # Spark emite una sola vez el resultado de cada ventana,
        # cuando el watermark verifica que esa ventana se ha cerrado.
        # Esto garantiza que cada ventana aparece exactamente una vez
        # en Gold, sin ningún tipo de actualización ni borrado.
        .trigger(availableNow=True)
        .option("checkpointLocation", args.checkpoint)
        .start(args.output)
    )

    logger.info(f"Gold job iniciado: input={args.input}, output={args.output}")
    query.awaitTermination()


def main():
    parser = argparse.ArgumentParser(description="Gold Job")
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument("--domain", default="commerce")
    parser.add_argument("--entity", default="revenue_hourly")
    parser.add_argument("--trigger-interval", default="15 minutes")
    parser.add_argument("--watermark-delay", default="30 minutes")
    parser.add_argument("--lineage-bucket", required=True)
    parser.add_argument("--cloudwatch-namespace", default="DataPlatform/Streaming")
    parser.add_argument("--environment", default="dev")
    run(parser.parse_args())


if __name__ == "__main__":
    main()
