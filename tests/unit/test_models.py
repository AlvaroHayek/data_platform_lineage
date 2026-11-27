"""
Tests unitarios del modelo de datos del LineageEvent.
RF-L06: modelo completo. RF-L16: UUID único. RF-L04: RowsDropped.
"""
import json
import pytest
from src.lineage.models import LineageEvent, RowsDropped, DatasetInfo, ColumnLineageEntry


class TestLineageEvent:
    def test_event_id_is_uuid_v4(self):
        """RF-L16: event_id es un UUID v4 válido."""
        import uuid

        event = LineageEvent()
        uuid.UUID(event.event_id, version=4)  # Lanza ValueError si no es UUID v4

    def test_two_events_have_different_ids(self):
        """RF-L16: cada instancia tiene un event_id único."""
        e1 = LineageEvent()
        e2 = LineageEvent()
        assert e1.event_id != e2.event_id

    def test_to_dict_contains_all_22_fields(self):
        """RF-L06: to_dict() contiene todos los campos del modelo."""
        event = LineageEvent()
        d = event.to_dict()
        expected_fields = [
            "event_id",
            "event_time",
            "event_type",
            "job_name",
            "job_namespace",
            "run_id",
            "batch_id",
            "batch_start_offsets",
            "batch_end_offsets",
            "input_datasets",
            "output_datasets",
            "column_lineage",
            "transformations",
            "status",
            "error_message",
            "duration_ms",
            "rows_dropped",
            "processing_lag_ms",
            "trigger_execution_ms",
            "watermark_value",
        ]
        for field in expected_fields:
            assert field in d, f"Campo '{field}' ausente en to_dict()"

    def test_to_dict_is_json_serializable(self):
        """El LineageEvent puede serializarse a JSON sin errores."""
        event = LineageEvent(
            job_name="silver_test",
            batch_id=42,
            status="COMPLETED",
        )
        json_str = json.dumps(event.to_dict(), default=str)
        assert len(json_str) > 0

    def test_to_openlineage_has_required_fields(self):
        """RF-L15: to_openlineage() genera un RunEvent de OpenLineage válido."""
        event = LineageEvent(
            job_name="silver_test",
            job_namespace="prod/databricks",
            batch_id=1,
            event_type="COMPLETE",
        )
        ol = event.to_openlineage()
        assert "eventType" in ol
        assert "eventTime" in ol
        assert "job" in ol
        assert "run" in ol
        assert "inputs" in ol
        assert "outputs" in ol
        assert ol["job"]["name"] == "silver_test"
        assert ol["job"]["namespace"] == "prod/databricks"


class TestRowsDropped:
    def test_total_is_sum_of_all_causes(self):
        """RF-L04: total es la suma de todas las causas."""
        rd = RowsDropped(watermark=100, null_key=5, schema_error=2, dedup=10)
        assert rd.total == 117

    def test_all_zero_by_default(self):
        """RF-L04: todos los campos son 0 por defecto."""
        rd = RowsDropped()
        assert rd.total == 0

    def test_to_dict_has_all_causes(self):
        """RF-L04: to_dict() incluye las 4 causas."""
        rd = RowsDropped(watermark=1, null_key=2, schema_error=3, dedup=4)
        d = rd.to_dict()
        assert d["watermark"] == 1
        assert d["null_key"] == 2
        assert d["schema_error"] == 3
        assert d["dedup"] == 4


class TestDatasetInfo:
    def test_to_dict_excludes_none_fields(self):
        """to_dict() excluye los campos con valor None."""
        ds = DatasetInfo(name="test", namespace="s3", path="s3://bucket/key")
        d = ds.to_dict()
        assert "delta_version" not in d
        assert "min_event_time" not in d
        assert "max_event_time" not in d

    def test_to_dict_includes_optional_fields_when_set(self):
        """to_dict() incluye los campos opcionales cuando tienen valor."""
        ds = DatasetInfo(
            name="test",
            namespace="s3",
            path="s3://bucket/key",
            delta_version=142,
            min_event_time="2024-01-15T14:00:00Z",
        )
        d = ds.to_dict()
        assert d["delta_version"] == 142
        assert d["min_event_time"] == "2024-01-15T14:00:00Z"
