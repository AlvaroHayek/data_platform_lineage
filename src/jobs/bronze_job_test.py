"""
Bronze Job Test — Versión simplificada para escenarios E1-E4.
Lee datos sintéticos desde S3 en lugar de Kafka.
"""
import argparse
import logging
import json
import boto3
import uuid
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp
from lineage.emitter import LineageEmitter

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def generate_test_data(s3_bucket: str, num_records: int = 1000,
                       aws_key: str = "", aws_secret: str = "") -> str:
    """Genera datos sintéticos de órdenes en S3."""
    session = boto3.Session(
        aws_access_key_id=aws_key if aws_key else None,
        aws_secret_access_key=aws_secret if aws_secret else None,
        region_name="eu-west-1"
    )
    s3 = session.client("s3")
    
    records = []
    for i in range(num_records):
        records.append({
            "order_id": str(uuid.uuid4()),
            "customer_id": f"customer_{i % 100}",
            "total_amount": round(10.0 + (i % 500), 2),
            "domain": "commerce",
            "event_time": datetime.utcnow().isoformat(),
            "status": "COMPLETED"
        })
    
    key = f"input/orders/batch_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.json"
    s3.put_object(
        Bucket=s3_bucket,
        Key=key,
        Body="\n".join(json.dumps(r) for r in records)
    )
    logger.info(f"Generados {num_records} registros en s3://{s3_bucket}/{key}")
    return f"s3://{s3_bucket}/{key}"


def run(args: argparse.Namespace) -> None:
    spark = SparkSession.builder.getOrCreate()

    spark.streams.addListener(LineageEmitter(
        job_name="bronze_orders_test",
        s3_bucket=args.lineage_bucket,
        cloudwatch_namespace=args.cloudwatch_namespace,
        environment=args.environment,
    ))

    # Generar datos sintéticos
    generate_test_data(args.input_bucket, args.num_records, args.aws_access_key, args.aws_secret_key)

    # Leer desde S3 con autoLoader
    df_raw = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{args.checkpoint}/schema")
        .load(f"s3://{args.input_bucket}/input/orders/")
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
        df_bronze.writeStream
        .format("delta")
        .outputMode("append")
        .trigger(availableNow=True)
        .option("checkpointLocation", args.checkpoint)
        .option("path", args.output)
        .start()
    )

    query.awaitTermination()
    logger.info("Bronze test job completado.")


def main():
    parser = argparse.ArgumentParser(description="Bronze Test Job")
    parser.add_argument("--input-bucket", default="datalake-dev-428708742053")
    parser.add_argument("--output", default="s3://datalake-dev-428708742053/bronze/orders/")
    parser.add_argument("--checkpoint", default="s3://checkpoints-dev-428708742053/bronze/orders/")
    parser.add_argument("--lineage-bucket", default="lineage-store-dev-428708742053")
    parser.add_argument("--cloudwatch-namespace", default="DataPlatform/Streaming/Dev")
    parser.add_argument("--environment", default="dev")
    parser.add_argument("--num-records", type=int, default=1000)
    parser.add_argument("--aws-access-key", default="")
    parser.add_argument("--aws-secret-key", default="")
    run(parser.parse_args())


if __name__ == "__main__":
    main()