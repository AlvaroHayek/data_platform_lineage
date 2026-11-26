"""
RF-L10: persistencia del LineageEvent en S3 con estructura particionada.
RNF-S04: cifrado SSE-S3 (AES-256) obligatorio en todas las escrituras.
RF-L14: degradación elegante — los fallos no interrumpen el pipeline.
"""
import json
import logging
from datetime import datetime, timezone
import boto3
from botocore.exceptions import ClientError
from .models import LineageEvent

logger = logging.getLogger(__name__)


class S3LineageWriter:
    """
    Escribe LineageEvents en S3 con estructura particionada por job y fecha.
    RF-L10: s3://lineage-store/{job_name}/{yyyy}/{MM}/{dd}/batch_{id}_{uuid}.json
    """

    def __init__(self, bucket: str, prefix: str = "",
                 aws_access_key_id=None, aws_secret_access_key=None):
        # self.s3 = boto3.client("s3") Usa credenciales del entorno pero no hay ninguna en Databricks
        self.s3 = boto3.client("s3", region_name="eu-west-1",
                               aws_access_key_id=aws_access_key_id, 
                               aws_secret_access_key=aws_secret_access_key,
                               )
        self.bucket = bucket
        self.prefix = prefix.rstrip("/")

    def write(self, event: LineageEvent) -> str:
        """
        Escribe el LineageEvent en S3 con cifrado SSE-S3.
        Retorna la clave S3 del fichero escrito.
        RNF-S04: ServerSideEncryption='AES256' obligatorio.
        """
        dt = datetime.now(timezone.utc)
        key = self._build_key(event, dt)
        body = json.dumps(event.to_dict(), default=str, ensure_ascii=False).encode("utf-8")

        self.s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=body,
            ContentType="application/json",
            ServerSideEncryption="AES256",  # RNF-S04: cifrado SSE-S3
        )

        logger.info(
            f"LineageEvent escrito en s3://{self.bucket}/{key} "
            f"({len(body)} bytes, batch_id={event.batch_id})"
        )
        return f"s3://{self.bucket}/{key}"

    def _build_key(self, event: LineageEvent, dt: datetime) -> str:
        """
        RF-L10: estructura particionada por job_name y fecha.
        Ejemplo: bronze_orders/2024/01/15/batch_0047_a3f8c2d1.json
        """
        parts = [
            event.job_name,
            f"{dt.year}",
            f"{dt.month:02d}",
            f"{dt.day:02d}",
            f"batch_{event.batch_id:06d}_{event.event_id}.json",
        ]
        if self.prefix:
            parts = [self.prefix] + parts
        return "/".join(parts)
