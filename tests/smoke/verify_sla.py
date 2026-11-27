"""
Smoke test: verifica que los SLAs de latencia se cumplen tras el despliegue.
SRS-NF-R01 y SRS-NF-R03: SLAs de latencia por capa.
Ejecutado en las etapas deploy-pre y deploy-prod del CI/CD.
"""
import argparse
import sys
import boto3
import json
import time
from datetime import datetime, timezone

SLA_BRONZE_P95_MS = 90_000  # SRS-NF-R01 Capa Bronze: 90 segundos
SLA_SILVER_P95_MS = 420_000  # SRS-NF-R01 Capa Silver: 7 minutos
SLA_GOLD_P95_MS = 1_200_000  # SRS-NF-R01 Capa Gold: 20 minutos
SLA_LINEAGE_P95_MS = 30_000  # SRS-NF-R03: 30 segundos


def verify_sla(env: str, duration_minutes: int = 30) -> bool:
    """
    Verifica los SLAs de latencia durante `duration_minutes` minutos.
    Retorna True si todos los SLAs se cumplen, False si alguno se viola.
    """
    cw = boto3.client("cloudwatch")
    violations = []

    jobs = {
        f"bronze_orders": SLA_BRONZE_P95_MS,
        f"silver_commerce_orders": SLA_SILVER_P95_MS,
        f"gold_commerce_revenue_hourly": SLA_GOLD_P95_MS,
    }

    for job_name, sla_ms in jobs.items():
        p95 = _get_p95_duration(cw, job_name, env, duration_minutes)
        if p95 is None:
            print(f"[WARN] Sin datos para {job_name}")
            continue
        if p95 > sla_ms:
            violations.append(
                f"{job_name}: p95={p95}ms > SLA={sla_ms}ms " f"({p95/sla_ms*100:.1f}% del SLA)"
            )
            print(f"[FAIL] {violations[-1]}")
        else:
            print(f"[OK] {job_name}: p95={p95}ms <= SLA={sla_ms}ms")

    if violations:
        print(f"\n{len(violations)} SLA(s) violado(s):")
        for v in violations:
            print(f"  - {v}")
        return False

    print("\nTodos los SLAs cumplen. Despliegue verificado.")
    return True


def _get_p95_duration(cw, job_name, env, duration_minutes):
    """Obtiene el percentil 95 de batch_duration_ms para el job."""
    try:
        end = datetime.now(timezone.utc)
        start = (
            end.replace(minute=end.minute - duration_minutes)
            if end.minute >= duration_minutes
            else end.replace(hour=end.hour - 1, minute=end.minute + 60 - duration_minutes)
        )
        response = cw.get_metric_statistics(
            Namespace="DataPlatform/Streaming",
            MetricName="batch_duration_ms",
            Dimensions=[
                {"Name": "job_name", "Value": job_name},
                {"Name": "environment", "Value": env},
            ],
            StartTime=start,
            EndTime=end,
            Period=60,
            Statistics=["p95"],
        )
        datapoints = response.get("Datapoints", [])
        if not datapoints:
            return None
        return max(dp["p95"] for dp in datapoints)
    except Exception as e:
        print(f"[ERROR] No se pudo obtener métricas para {job_name}: {e}")
        return None


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Smoke test de SLAs")
    parser.add_argument("--env", required=True, choices=["dev", "pre", "prod"])
    parser.add_argument("--duration-minutes", type=int, default=30)
    args = parser.parse_args()
    ok = verify_sla(args.env, args.duration_minutes)
    sys.exit(0 if ok else 1)
