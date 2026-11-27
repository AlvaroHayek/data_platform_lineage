"""
Bronze Job — Ingesta y persistencia raw.
SRS-F-P01: ingesta desde múltiples fuentes (Kafka / Kinesis / S3)
SRS-F-P02: deserialización Avro con Schema Registry
SRS-F-P06: persistencia raw sin transformaciones sobre el contenido
SRS-F-L01: captura transparente del linaje (una sola línea en el bootstrap)
"""
import argparse
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.avro.functions import from_avro
from lineage.emitter import LineageEmitter

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def _fetch_schema_from_registry(registry_url: str, topic: str) -> str:
    """SRS-F-P02: obtiene el schema Avro del Schema Registry."""
    import requests

    url = f"{registry_url}/subjects/{topic}-value/versions/latest"
    response = requests.get(url, timeout=10)
    response.raise_for_status()
    return response.json()["schema"]


def run(args: argparse.Namespace) -> None:
    spark = SparkSession.builder.getOrCreate()

    # SRS-F-L01: captura transparente — UNA SOLA LÍNEA, sin tocar la lógica de negocio.
    # El job no sabe que existe el LineageEmitter lo que puede hacer que el job sea
    # totalmente agnóstico a la plataforma de linaje.
    spark.streams.addListener(
        LineageEmitter(
            job_name=f"bronze_{args.topic.replace('-', '_')}",
            s3_bucket=args.lineage_bucket,
            cloudwatch_namespace=args.cloudwatch_namespace,
            environment=args.environment,
        )
    )

    # SRS-F-P02: schema Avro desde Schema Registry (cacheado localmente).
    # La caché evita que se haga una llamada HTTP al Schema Registry por cada mensaje.
    # Sin ella, el Schema Registry sería un punto de fallo capaz de degradar el
    # throughput del job de Bronze.
    schema_str = _fetch_schema_from_registry(args.schema_registry, args.topic)

    # SRS-F-P01: lectura desde Kafka con TLS obligatorio (SRS-NF-S05)
    df_raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.kafka_brokers)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("kafka.security.protocol", "SSL")
        .load()
    )

    # SRS-F-P06: sin transformaciones sobre el contenido — solo metadatos de ingesta
    # Sólo se añaden 4 metadatos de ingesta y la función from_avro deserializa el
    # payload binario de Kafka mediante el schema obtenido del Schema Registry.
    df_bronze = df_raw.select(
        from_avro(col("value"), schema_str).alias("data"),
        col("topic").alias("_source_topic"),
        col("partition").alias("_partition"),
        col("offset").alias("_offset"),
        current_timestamp().alias("_ingest_timestamp"),
    )

    # Escritura en S3 Bronze con Delta Lake (append-only, SRS-NF-S04: cifrado en S3)
    # outputMode("append"): Bronze no sobreescribe, sólo añade
    # mergeSchema: false - Bronze no acepta cambios en el schema pues modificaría el
    # contrato de datos raw
    query = (
        df_bronze.writeStream.format("delta")
        .outputMode("append")
        .trigger(processingTime=args.trigger_interval)
        .option("checkpointLocation", args.checkpoint)
        .option("path", args.output)
        .start()
    )

    logger.info(f"Bronze job iniciado: topic={args.topic}, output={args.output}")
    spark.streams.awaitAnyTermination()


# Se deben añadir todos los argumentos al lado de la ejecución
# "python -m src.jobs.silver_job" para procesar adecuadamente el job.
def main():
    parser = argparse.ArgumentParser(description="Bronze Job")
    parser.add_argument("--topic", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument("--kafka-brokers", required=True)
    parser.add_argument("--schema-registry", required=True)
    parser.add_argument("--trigger-interval", default="60 seconds")
    parser.add_argument("--starting-offsets", default="latest")
    parser.add_argument("--lineage-bucket", required=True)
    parser.add_argument("--cloudwatch-namespace", default="DataPlatform/Streaming")
    parser.add_argument("--environment", default="dev")
    run(parser.parse_args())


if __name__ == "__main__":
    main()
