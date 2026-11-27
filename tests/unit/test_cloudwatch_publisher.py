"""
Tests unitarios del CloudWatchPublisher.
RF-O01, RF-O02: métricas y modelo de dimensiones.
RNF-E09: circuit breaker.
"""
import pytest
from unittest.mock import MagicMock, patch
from src.lineage.cloudwatch import CloudWatchPublisher
from src.lineage.models import LineageEvent, RowsDropped
import src.lineage.cloudwatch as cw_module


def make_publisher():
    with patch("boto3.client"):
        pub = CloudWatchPublisher(
            namespace="Test/Streaming",
            job_name="silver_test",
            environment="test",
        )
        pub.cw = MagicMock()
        return pub


def make_event(status="COMPLETED", batch_id=1):
    return LineageEvent(
        job_name="silver_test",
        batch_id=batch_id,
        status=status,
        duration_ms=4500,
        processing_lag_ms=12000,
        trigger_execution_ms=4500,
        rows_dropped=RowsDropped(watermark=10, null_key=2, schema_error=0, dedup=5),
        watermark_value="2024-01-15T14:00:00Z",
    )


class TestDimensionModel:
    def test_batch_id_present_in_status_metric(self):
        """RF-O02: batch_id presente en métricas de estado."""
        pub = make_publisher()
        event = make_event(batch_id=2847)
        pub.publish(event)

        calls = pub.cw.put_metric_data.call_args_list
        all_metrics = []
        for c in calls:
            all_metrics.extend(c.kwargs.get("MetricData", []))

        status_metrics = [m for m in all_metrics if m["MetricName"] == "batch_status"]
        assert len(status_metrics) == 1
        dim_names = [d["Name"] for d in status_metrics[0]["Dimensions"]]
        assert "batch_id" in dim_names
        batch_dim = next(d for d in status_metrics[0]["Dimensions"] if d["Name"] == "batch_id")
        assert batch_dim["Value"] == "2847"

    def test_batch_id_absent_in_throughput_metrics(self):
        """RF-O02: batch_id ausente en métricas de rendimiento (evitar alta cardinalidad)."""
        pub = make_publisher()
        event = make_event()
        pub.publish(event)

        calls = pub.cw.put_metric_data.call_args_list
        all_metrics = []
        for c in calls:
            all_metrics.extend(c.kwargs.get("MetricData", []))

        throughput_metrics = [
            m
            for m in all_metrics
            if m["MetricName"] in ("processing_lag_ms", "trigger_execution_ms", "watermark_lag_ms")
        ]
        for m in throughput_metrics:
            dim_names = [d["Name"] for d in m["Dimensions"]]
            assert "batch_id" not in dim_names

    def test_batch_status_zero_on_completed(self):
        """RF-O07: batch_status=0 cuando el batch completa correctamente."""
        pub = make_publisher()
        event = make_event(status="COMPLETED")
        pub.publish(event)

        calls = pub.cw.put_metric_data.call_args_list
        all_metrics = []
        for c in calls:
            all_metrics.extend(c.kwargs.get("MetricData", []))

        status = next(m for m in all_metrics if m["MetricName"] == "batch_status")
        assert status["Value"] == 0.0

    def test_batch_status_one_on_failed(self):
        """RF-O07: batch_status=1 cuando el batch falla."""
        pub = make_publisher()
        event = make_event(status="FAILED")
        pub.publish(event)

        calls = pub.cw.put_metric_data.call_args_list
        all_metrics = []
        for c in calls:
            all_metrics.extend(c.kwargs.get("MetricData", []))

        status = next(m for m in all_metrics if m["MetricName"] == "batch_status")
        assert status["Value"] == 1.0


class TestCircuitBreaker:
    def setup_method(self):
        """Reset circuit breaker state antes de cada test."""
        cw_module._cb_open = False
        cw_module._cb_open_until = 0.0
        cw_module._cb_failures = 0

    def test_circuit_breaker_opens_after_threshold_failures(self):
        """RNF-E09: circuit breaker se abre tras 3 fallos consecutivos."""
        pub = make_publisher()
        pub.cw.put_metric_data.side_effect = Exception("CloudWatch unavailable")
        event = make_event()

        for _ in range(3):
            pub.publish(event)

        assert cw_module._cb_open is True

    def test_circuit_breaker_skips_publish_when_open(self):
        """RNF-E09: circuit breaker abierto suspende la publicación."""
        pub = make_publisher()
        cw_module._cb_open = True
        cw_module._cb_open_until = 9999999999.0  # Far future

        event = make_event()
        pub.publish(event)

        pub.cw.put_metric_data.assert_not_called()
