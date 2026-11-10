"""
Promueve el deployment canary al porcentaje indicado (tipicamente 100%).
Solo se ejecuta si verify_canary_metrics.py retorna exito.
"""
import argparse
import logging

logger = logging.getLogger(__name__)


def promote(pct: int, environment: str = "prod") -> None:
    """Promueve el nuevo cluster al porcentaje indicado del trafico."""
    logger.info(f"Promoviendo nuevo cluster al {pct}% del trafico en {environment}")
    print(f"[PROMOTE] Nuevo cluster promovido al {pct}% del trafico en {environment}")
    # En implementacion real: actualizar el grupo de instancias en Databricks


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description="Canary Promote")
    parser.add_argument("--pct", type=int, required=True)
    parser.add_argument("--env", default="prod")
    args = parser.parse_args()
    promote(args.pct, args.env)
