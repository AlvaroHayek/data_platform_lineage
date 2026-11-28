"""
Verifica que las metricas del nuevo cluster estan dentro de los SLAs
durante el periodo canary. Usado por el pipeline CI/CD.
"""
import argparse
import sys
import boto3
from datetime import datetime, timezone, timedelta

SLA_CHECKS = {
    "batch_status": {"max": 0, "stat": "Maximum"},         # RF-O07: ningún fallo
    "batch_duration_ms": {"max": 90_000, "stat": "p95"},   # RNF-R01 (Bronze)
    "rows_dropped_schema": {"max": 0, "stat": "Sum"},      # RF-O10: ningún error
}


def verify(env: str) -> bool:
    cw = boto3.client("cloudwatch")
    now = datetime.now(timezone.utc)
    start = now - timedelta(minutes=15)
    all_ok = True

    for metric_name, check in SLA_CHECKS.items():
        stat = check["stat"]
        is_extended = stat.startswith("p")

        kwargs = dict(
            Namespace="DataPlatform/Streaming",
            MetricName=metric_name,
            Dimensions=[{"Name": "environment", "Value": env}],
            StartTime=start,
            EndTime=now,
            Period=900,
        )
        if is_extended:
            kwargs["ExtendedStatistics"] = [stat]
        else:
            kwargs["Statistics"] = [stat]

        response = cw.get_metric_statistics(**kwargs)

        datapoints = response.get("Datapoints", [])
        if is_extended:
            value = next(
                (dp["ExtendedStatistics"][stat] for dp in datapoints if "ExtendedStatistics" in dp),
                None
            )
        else:
            value = next(
                (dp[stat] for dp in datapoints),
                None
            )

        if value is None:
            print(f"[WARN] Sin datos para {metric_name}")
            continue
        if value > check["max"]:
            print(f"[FAIL] {metric_name}: {value} > SLA {check['max']}")
            all_ok = False
        else:
            print(f"[OK] {metric_name}: {value} <= SLA {check['max']}")

    return all_ok


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", default="prod")
    args = parser.parse_args()
    sys.exit(0 if verify(args.env) else 1)
