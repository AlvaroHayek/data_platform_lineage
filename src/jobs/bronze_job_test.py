"""
Bronze Job Test — Lee desde S3 con AutoLoader, sin generación de datos.
"""
import argparse
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp
from lineage.emitter import LineageEmitter
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def run(args: argparse.Namespace) -> None:
    spark = SparkSession.builder.getOrCreate()

    # Leer credenciales AWS desde Databricks secrets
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
            job_name="bronze_orders_test",
            s3_bucket=args.lineage_bucket,
            cloudwatch_namespace=args.cloudwatch_namespace,
            environment=args.environment,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
        )
    )

    schema = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("total_amount", DoubleType(), True),
            StructField("domain", StringType(), True),
            StructField("event_time", StringType(), True),
            StructField("status", StringType(), True),
        ]
    )

    df_raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .schema(schema)
        .load(args.input_path)
    )
    df_bronze = df_raw.select(
        col("order_id"),
        col("customer_id"),
        col("total_amount"),
        col("domain"),
        col("event_time"),
        col("status"),
        current_timestamp().alias("_ingest_timestamp"),
    )
    query = (
        df_bronze.writeStream.format("delta")
        .outputMode("append")
        .trigger(availableNow=True)
        .option("checkpointLocation", args.checkpoint)
        .option("path", args.output)
        .start()
    )
    query.awaitTermination()
    logger.info("Bronze test job completado.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-path", default="s3://datalake-dev-<AWS_ACCOUNT_ID>/input/orders/")
    parser.add_argument("--output", default="s3://datalake-dev-<AWS_ACCOUNT_ID>/bronze/orders/")
    parser.add_argument(
        "--checkpoint", default="s3://checkpoints-dev-<AWS_ACCOUNT_ID>/bronze/orders/"
    )
    parser.add_argument("--lineage-bucket", default="lineage-store-dev-<AWS_ACCOUNT_ID>")
    parser.add_argument("--cloudwatch-namespace", default="DataPlatform/Streaming/Dev")
    parser.add_argument("--environment", default="dev")
    run(parser.parse_args())


if __name__ == "__main__":
    main()
