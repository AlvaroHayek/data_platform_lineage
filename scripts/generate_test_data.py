import json, uuid
from datetime import datetime, UTC

records = [
    {
        "order_id": str(uuid.uuid4()),
        "customer_id": f"customer_{i % 100}",
        "total_amount": round(10.0 + (i % 500), 2),
        "domain": "commerce",
        "event_time": datetime.now(UTC).isoformat(),
        "status": "COMPLETED"
    }
    for i in range(1000)
]
filename = f"batch_{datetime.now(UTC).strftime('%Y%m%d_%H%M%S')}.json"
with open(filename, "w") as f:
    f.write("\n".join(json.dumps(r) for r in records))
print(f"Fichero generado: {filename}")