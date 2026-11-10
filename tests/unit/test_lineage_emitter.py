"""
Tests unitarios del LineageEmitter.
SRS-NF-O06: cobertura mínima del 80%.
"""
import pytest
from unittest.mock import MagicMock, patch, call
from src.lineage.models import LineageEvent, RowsDropped, DatasetInfo
from src.lineage.emitter import LineageEmitter, _MockProgress


def make_emitter():
    with patch("src.lineage.emitter.S3LineageWriter"), \
         patch("src.lineage.emitter.CloudWatchPublisher"):
        return LineageEmitter(
            job_name="silver_test",
            s3_bucket="lineage-store-test",
            cloudwatch_namespace="Test/Streaming",
            environment="test",
        )


def make_progress(
    batch_id=1,
    watermark_drops=0,
    null_drops=0,
    schema_drops=0,
    dedup_drops=0,
    watermark_value="2024-01-15T14:00:00Z",
    num_output_rows=1000,
):
    progress = MagicMock()
    progress.batchId = batch_id
    progress.stateOperators = [MagicMock(
        numRowsDroppedByWatermark=watermark_drops,
        numRowsTotal=dedup_drops + 100,
        numRowsUpdated=100,
    )]
    progress.observedMetrics = {
        "null_key_drops": null_drops,
        "schema_error_drops": schema_drops,
    }
    progress.eventTime = {
        "watermark": watermark_value,
        "min": "2024-01-15T13:00:00Z",
        "max": "2024-01-15T14:00:00Z",
    }
    progress.durationMs = {"triggerExecution": 4500}
    progress.sources = [MagicMock(
        description="kafka:orders-events",
        numInputRows=1200,
        startOffset={"orders-events": {"0": 100}},
        endOffset={"orders-events": {"0": 1300}},
    )]
    progress.sink = MagicMock(description="s3://datalake/silver/orders/")
    progress.numOutputRows = num_output_rows
    progress.timestamp = "2024-01-15T14:05:00Z"
    return progress


class TestBuildLineageEvent:

    def test_completed_batch_has_correct_status(self):
        """SRS-F-L07: batch completado tiene status=COMPLETED."""
        emitter = make_emitter()
        progress = make_progress(batch_id=42)
        event = emitter._build_lineage_event(progress, "COMPLETED")
        assert event.status == "COMPLETED"
        assert event.batch_id == 42
        assert event.error_message is None

    def test_failed_batch_has_empty_output_datasets(self):
        """SRS-F-L07: batch fallido → output_datasets vacío."""
        emitter = make_emitter()
        progress = make_progress()
        event = emitter._build_lineage_event(
            progress, "FAILED",
            error_message="SchemaIncompatibleException: unit_price"
        )
        assert event.status == "FAILED"
        assert event.output_datasets == []
        assert "SchemaIncompatibleException" in event.error_message

    def test_event_id_is_unique_per_event(self):
        """SRS-F-L14: cada evento tiene un UUID v4 único."""
        emitter = make_emitter()
        progress = make_progress()
        e1 = emitter._build_lineage_event(progress, "COMPLETED")
        e2 = emitter._build_lineage_event(progress, "COMPLETED")
        assert e1.event_id != e2.event_id

    def test_watermark_value_captured(self):
        """SRS-F-L02: watermark activo capturado correctamente."""
        emitter = make_emitter()
        progress = make_progress(watermark_value="2024-01-15T13:30:00Z")
        event = emitter._build_lineage_event(progress, "COMPLETED")
        assert event.watermark_value == "2024-01-15T13:30:00Z"

    def test_batch_id_matches_progress(self):
        """SRS-F-O02: batch_id coincide con el del StreamingQueryProgress."""
        emitter = make_emitter()
        progress = make_progress(batch_id=2847)
        event = emitter._build_lineage_event(progress, "COMPLETED")
        assert event.batch_id == 2847

    def test_duration_ms_extracted(self):
        """Duración del trigger extraída del StreamingQueryProgress."""
        emitter = make_emitter()
        progress = make_progress()
        progress.durationMs = {"triggerExecution": 8500}
        event = emitter._build_lineage_event(progress, "COMPLETED")
        assert event.duration_ms == 8500


class TestRowsDropped:

    def test_watermark_drops_exact(self):
        """SRS-F-L04: drops por watermark exactos ±0."""
        emitter = make_emitter()
        progress = make_progress(watermark_drops=1214)
        event = emitter._build_lineage_event(progress, "COMPLETED")
        assert event.rows_dropped.watermark == 1214

    def test_null_key_drops_exact(self):
        """SRS-F-L04: drops por null_key exactos."""
        emitter = make_emitter()
        progress = make_progress(null_drops=3)
        event = emitter._build_lineage_event(progress, "COMPLETED")
        assert event.rows_dropped.null_key == 3

    def test_schema_error_drops_exact(self):
        """SRS-F-L04: drops por schema_error exactos."""
        emitter = make_emitter()
        progress = make_progress(schema_drops=98432)
        event = emitter._build_lineage_event(progress, "COMPLETED")
        assert event.rows_dropped.schema_error == 98432

    def test_all_drops_zero_when_no_errors(self):
        """SRS-F-L04: todos los drops son 0 en batch limpio."""
        emitter = make_emitter()
        progress = make_progress()
        event = emitter._build_lineage_event(progress, "COMPLETED")
        assert event.rows_dropped.watermark == 0
        assert event.rows_dropped.null_key == 0
        assert event.rows_dropped.schema_error == 0

    def test_rows_dropped_total_property(self):
        """RowsDropped.total es la suma de todas las causas."""
        rd = RowsDropped(watermark=100, null_key=5, schema_error=2, dedup=10)
        assert rd.total == 117


class TestEmitWithRetry:

    def test_successful_emit_on_first_attempt(self):
        """SRS-F-L12: émisión exitosa en el primer intento."""
        emitter = make_emitter()
        emitter._s3_writer.write = MagicMock(return_value="s3://bucket/key.json")
        emitter._cw_publisher.publish = MagicMock()
        event = LineageEvent(job_name="test", batch_id=1, status="COMPLETED")
        with patch("src.lineage.emitter.validate_lineage_event"):
            emitter._emit_with_retry(event)
        emitter._s3_writer.write.assert_called_once()
        emitter._cw_publisher.publish.assert_called_once()

    def test_retries_on_transient_s3_failure(self):
        """SRS-F-L12: reintento ante fallo transitorio de S3."""
        emitter = make_emitter()
        call_count = {"n": 0}

        def mock_write(event):
            call_count["n"] += 1
            if call_count["n"] < 2:
                raise ConnectionError("S3 transient error")
            return "s3://bucket/key.json"

        emitter._s3_writer.write = mock_write
        emitter._cw_publisher.publish = MagicMock()
        event = LineageEvent(job_name="test", batch_id=1, status="COMPLETED")

        with patch("src.lineage.emitter.validate_lineage_event"), \
             patch("time.sleep"):
            emitter._emit_with_retry(event)

        assert call_count["n"] == 2  # 1 fallo + 1 éxito

    def test_pipeline_continues_on_permanent_failure(self):
        """SRS-NF-E08: fallo definitivo no lanza excepción — el pipeline continúa."""
        emitter = make_emitter()
        emitter._s3_writer.write = MagicMock(
            side_effect=Exception("Permanent S3 failure")
        )
        event = LineageEvent(job_name="test", batch_id=1, status="COMPLETED")

        with patch("src.lineage.emitter.validate_lineage_event"), \
             patch("time.sleep"):
            # No debe lanzar ninguna excepción
            emitter._emit_with_retry(event)  # Solo loguea el error


class TestOnQueryProgress:

    def test_on_query_progress_does_not_raise(self):
        """SRS-NF-E08: onQueryProgress captura excepciones antes de propagarlas a Spark."""
        emitter = make_emitter()
        emitter._build_lineage_event = MagicMock(
            side_effect=Exception("Unexpected error")
        )
        mock_event = MagicMock()
        mock_event.progress = make_progress()
        # No debe lanzar excepción
        emitter.onQueryProgress(mock_event)

    def test_on_query_terminated_with_exception_emits_failed_event(self):
        """SRS-F-L07: onQueryTerminated con excepción emite LineageEvent FAILED."""
        emitter = make_emitter()
        emitter._last_progress = {"mock-query-id": make_progress()}
        submitted_events = []

        def mock_submit(fn, event):
            submitted_events.append(event)

        emitter._executor.submit = mock_submit
        emitter._build_lineage_event = MagicMock(
            return_value=LineageEvent(status="FAILED", error_message="SchemaError")
        )

        mock_event = MagicMock()
        mock_event.id = "mock-query-id"
        mock_event.exception = "SchemaIncompatibleException: unit_price"
        emitter.onQueryTerminated(mock_event)

        assert len(submitted_events) == 1
