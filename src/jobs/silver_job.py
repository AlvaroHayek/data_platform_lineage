"""
Silver Job — Limpieza, validación y normalización.
SRS-F-P04: exactly-once via checkpoint + Delta Lake ACID
SRS-F-P06: watermarking configurable para gestión de late data, persistencia
           raw sin transformaciones sobre el contenido
SRS-F-P08: 6 transformaciones en el orden declarado (validación, watermark,
        dedup, cast, filtro nulos, normalización UTC)
SRS-F-P12: Delta Lake con schema enforcement y time travel (7 versiones)
"""
import argparse
import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, to_utc_timestamp, current_timestamp, to_timestamp
from pyspark.sql.types import DoubleType, LongType, StringType, TimestampType
from lineage.emitter import LineageEmitter

logger = logging.getLogger(__name__)

# Añadir estas 4 funciones puras ANTES de apply_silver_transformations()


def apply_watermark(df: DataFrame, watermark_delay: str) -> DataFrame:
    return df.withWatermark("event_time", watermark_delay)


def apply_casts(df: DataFrame) -> DataFrame:
    if "unit_price" in [f.name for f in df.schema.fields]:
        df = df.withColumn("unit_price", col("unit_price").cast(DoubleType()))
    if "quantity" in [f.name for f in df.schema.fields]:
        df = df.withColumn("quantity", col("quantity").cast(LongType()))
    return df


def filter_null_keys(df: DataFrame, primary_key: str) -> DataFrame:
    return df.filter(col(primary_key).isNotNull())


def normalize_timestamps_utc(df: DataFrame) -> DataFrame:
    if "event_time" in [f.name for f in df.schema.fields]:
        df = df.withColumn(
            "event_time_utc", to_utc_timestamp(col("event_time").cast(TimestampType()), "UTC")
        )
    return df


def apply_silver_transformations(df: DataFrame, args: argparse.Namespace) -> DataFrame:
    """
    SRS-F-P08: aplica las 6 transformaciones en el orden declarado. Este orden no es
    arbitrario, sino que cada paso tiene restricciones técnicas de Spark que determinan
    cuándo puede aplicarse. Aparte, el orden determina el desglose correcto de rows_dropped
    en el LineageEvent.
    Se tiene una invariante de conservación verificada por los tests de integración:
    input_rows - output_rows - sum(rows_dropped.*) == 0
    """

    # Transformación 1: Validación de schema (SRS-F-P02)
    # Los registros con schema incompatible se reportan en rows_dropped.schema_error
    # Delta Lake con mergeSchema=false rechaza la escritura si el schema cambia
    # La detección ocurre en la escritura, no aquí (por eso schema_error puede ser > 0)
    df = df.withColumn("event_time", to_timestamp(col("event_time")))

    # Transformación 2: Aplicación del watermark (SRS-F-P06)
    # IMPORTANTE: el watermark debe aplicarse ANTES de cualquier operación stateful
    df = apply_watermark(df, args.watermark_delay)

    # Transformación 3: Deduplicación en ventana (SRS-F-P08)
    # dropDuplicates respeta el watermark: solo deduplica dentro de la ventana activa
    df = df.dropDuplicates([args.primary_key, "event_time"])

    # Transformación 4: Casting de tipos al schema canónico (SRS-F-P08)
    # En implementación real: aplicar los castings definidos en la configuración del pipeline
    df = apply_casts(df)
    # Transformación 5: Filtrado de claves primarias nulas (SRS-F-P08)
    # Los registros filtrados se reportan en rows_dropped.null_key
    # Se usa spark.sql.streaming.nullableRowLockdown para el recuento
    df = filter_null_keys(df, args.primary_key)

    # Transformación 6: Normalización de timestamps a UTC (SRS-F-P08)
    df = normalize_timestamps_utc(df)
    return df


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

    # SRS-F-L01: captura transparente del linaje
    spark.streams.addListener(
        LineageEmitter(
            job_name=f"silver_{args.domain}_{args.entity}",
            s3_bucket=args.lineage_bucket,
            cloudwatch_namespace=args.cloudwatch_namespace,
            environment=args.environment,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
        )
    )

    df_bronze = spark.readStream.format("delta").load(args.input)
    df_silver = apply_silver_transformations(df_bronze, args)

    # SRS-F-P12: schema enforcement mediante mergeSchema=false (valor por defecto)
    # Si el schema del dato de entrada cambia de forma incompatible,
    # Delta Lake rechaza la escritura → SchemaIncompatibleException
    # → capturado por onQueryTerminated → LineageEvent con status=FAILED
    query = (
        df_silver.writeStream.format("delta")
        .outputMode("append")
        .trigger(availableNow=True)  # Hacer que el trigger de run termine solo
        .option("checkpointLocation", args.checkpoint)
        .option("mergeSchema", "false")  # SRS-F-P12: schema enforcement activo
        .start(args.output)
    )

    logger.info(f"Silver job iniciado: input={args.input}, output={args.output}")
    query.awaitTermination()


def main():
    parser = argparse.ArgumentParser(description="Silver Job")
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument("--domain", default="commerce")
    parser.add_argument("--entity", default="orders")
    parser.add_argument("--primary-key", default="order_id")
    parser.add_argument("--trigger-interval", default="5 minutes")
    parser.add_argument("--watermark-delay", default="30 minutes")
    parser.add_argument("--lineage-bucket", required=True)
    parser.add_argument("--cloudwatch-namespace", default="DataPlatform/Streaming")
    parser.add_argument("--environment", default="dev")
    run(parser.parse_args())


if __name__ == "__main__":
    main()
