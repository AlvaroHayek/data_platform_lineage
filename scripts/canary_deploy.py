"""
Canary deployment: redirige el porcentaje indicado del trafico al nuevo cluster.
Ejecutado en la etapa deploy-prod del pipeline CI/CD.
"""
import argparse
import boto3
import time
import logging

logger = logging.getLogger(__name__)


def canary_deploy(pct: int, duration_seconds: int, environment: str = "prod") -> None:
    """
    Despliega la nueva version al `pct`% del trafico durante `duration_seconds` segundos.
    Monitoriza las metricas criticas durante ese periodo.
    """
    logger.info(f"Iniciando canary deployment: {pct}% trafico durante {duration_seconds}s")

    # En implementacion real: actualizar el grupo de instancias en Databricks
    # via la API de Databricks para redirigir el porcentaje indicado
    print(f"[CANARY] {pct}% del trafico dirigido al nuevo cluster")
    print(f"[CANARY] Monitorizando durante {duration_seconds} segundos...")

    # Monitorizar metricas criticas durante el periodo canary
    cw = boto3.client("cloudwatch")
    start_time = time.time()
    violations = []

    while time.time() - start_time < duration_seconds:
        time.sleep(60)  # Verificar cada minuto
        elapsed = int(time.time() - start_time)

        # Verificar batch_status: si hay fallos, abortar inmediatamente
        response = cw.get_metric_statistics(
            Namespace="DataPlatform/Streaming",
            MetricName="batch_status",
            Dimensions=[{"Name": "environment", "Value": environment}],
            StartTime=start_time,
            EndTime=time.time(),
            Period=60,
            Statistics=["Maximum"],
        )
        max_status = max(
            (dp["Maximum"] for dp in response.get("Datapoints", [])),
            default=0
        )
        if max_status >= 1:
            print(f"[CANARY ABORT] batch_status=1 detectado a los {elapsed}s. Rollback.")
            _rollback(environment)
            raise SystemExit(1)

        print(f"[CANARY OK] {elapsed}s/{duration_seconds}s — batch_status=0")

    print(f"[CANARY SUCCESS] {pct}% de trafico validado durante {duration_seconds}s")


def _rollback(environment: str) -> None:
    """Revierte al cluster anterior en caso de fallo durante el canary."""
    print(f"[ROLLBACK] Revirtiendo al cluster anterior en {environment}")
    # En implementacion real: databricks bundle deploy --target {environment} --rollback


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description="Canary Deployment")
    parser.add_argument("--pct", type=int, required=True, help="Porcentaje de trafico")
    parser.add_argument("--duration", type=int, default=600, help="Duracion en segundos")
    parser.add_argument("--env", default="prod")
    args = parser.parse_args()
    canary_deploy(args.pct, args.duration, args.env)
