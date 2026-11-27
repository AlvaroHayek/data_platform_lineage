"""
Modelo de datos del LineageEvent — 22 campos en 3 bloques.
SRS-F-L05: modelo completo y estructurado del LineageEvent.
SRS-F-L14: identificador único e inmutable por evento (UUID v4).
"""
from __future__ import annotations
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional
import uuid


@dataclass
class DatasetInfo:
    """SRS-F-L06: describe un dataset de entrada o salida de un micro-batch."""

    name: str
    namespace: str
    path: str
    format: str = "delta"
    num_rows_read: int = 0
    num_rows_written: int = 0
    delta_version: Optional[int] = None
    min_event_time: Optional[str] = None
    max_event_time: Optional[str] = None
    schema_version: Optional[str] = None

    def to_dict(self) -> dict:
        return {k: v for k, v in self.__dict__.items() if v is not None}


@dataclass
class ColumnLineageEntry:
    """SRS-F-L06: mapea campo origen -> campo destino con tipo de transformación."""

    input_field: str
    output_field: Optional[str]
    transformation: str  # IDENTITY | CAST | AGGREGATE | DERIVE | FILTER

    def to_dict(self) -> dict:
        return self.__dict__


@dataclass
class RowsDropped:
    """
    SRS-F-L04: desglose de registros descartados por causa.
    Invariante: input_rows - output_rows - total == 0
    """

    watermark: int = 0
    null_key: int = 0
    schema_error: int = 0
    dedup: int = 0

    @property
    def total(self) -> int:
        return self.watermark + self.null_key + self.schema_error + self.dedup

    def to_dict(self) -> dict:
        return self.__dict__


@dataclass
class LineageEvent:
    """
    Unidad de información de linaje — 22 campos en 3 bloques.
    SRS-F-L05: modelo completo. RF-L16: event_id inmutable (UUID v4).
    """

    # Bloque 1: Contexto de ejecución
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    event_time: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    event_type: str = "COMPLETE"  # START | COMPLETE | FAIL | REPROCESS
    job_name: str = ""
    job_namespace: str = ""
    run_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    batch_id: int = 0  # RF-O02: clave de correlación universal
    batch_start_offsets: dict = field(default_factory=dict)  # RF-L03
    batch_end_offsets: dict = field(default_factory=dict)  # RF-L03

    # Bloque 2: Datasets
    input_datasets: list = field(default_factory=list)  # RF-L07
    output_datasets: list = field(default_factory=list)  # RF-L07 (vacío si FAILED)
    column_lineage: list = field(default_factory=list)  # RF-L08
    transformations: list = field(default_factory=list)

    # Bloque 3: Métricas de ejecución
    status: str = "RUNNING"  # RUNNING | COMPLETED | FAILED
    error_message: Optional[str] = None  # RF-L09: stack trace si FAILED
    duration_ms: int = 0
    rows_dropped: RowsDropped = field(default_factory=RowsDropped)  # RF-L04
    processing_lag_ms: int = 0
    trigger_execution_ms: int = 0
    watermark_value: Optional[str] = None  # RF-L05

    def to_dict(self) -> dict:
        return {
            "event_id": self.event_id,
            "event_time": self.event_time,
            "event_type": self.event_type,
            "job_name": self.job_name,
            "job_namespace": self.job_namespace,
            "run_id": self.run_id,
            "batch_id": self.batch_id,
            "batch_start_offsets": self.batch_start_offsets,
            "batch_end_offsets": self.batch_end_offsets,
            "input_datasets": [
                d.to_dict() if hasattr(d, "to_dict") else d for d in self.input_datasets
            ],
            "output_datasets": [
                d.to_dict() if hasattr(d, "to_dict") else d for d in self.output_datasets
            ],
            "column_lineage": [
                c.to_dict() if hasattr(c, "to_dict") else c for c in self.column_lineage
            ],
            "transformations": self.transformations,
            "status": self.status,
            "error_message": self.error_message,
            "duration_ms": self.duration_ms,
            "rows_dropped": self.rows_dropped.to_dict(),
            "processing_lag_ms": self.processing_lag_ms,
            "trigger_execution_ms": self.trigger_execution_ms,
            "watermark_value": self.watermark_value,
        }

    def to_openlineage(self) -> dict:
        """SRS-F-L13: serializa como RunEvent de OpenLineage."""
        return {
            "eventType": self.event_type,
            "eventTime": self.event_time,
            "job": {"namespace": self.job_namespace, "name": self.job_name},
            "run": {
                "runId": self.run_id,
                "facets": {
                    "microBatchContext": {
                        "_producer": "data-platform-lineage/1.0.0",
                        "batchId": self.batch_id,
                        "startOffsets": self.batch_start_offsets,
                        "endOffsets": self.batch_end_offsets,
                        "watermarkValue": self.watermark_value,
                    },
                    "rowsDropped": {
                        "_producer": "data-platform-lineage/1.0.0",
                        "watermark": self.rows_dropped.watermark,
                        "nullKey": self.rows_dropped.null_key,
                        "schemaError": self.rows_dropped.schema_error,
                        "dedup": self.rows_dropped.dedup,
                    },
                },
            },
            "inputs": [
                {"namespace": d.get("namespace", ""), "name": d.get("name", "")}
                for d in self.input_datasets
            ],
            "outputs": [
                {"namespace": d.get("namespace", ""), "name": d.get("name", "")}
                for d in self.output_datasets
            ],
        }
