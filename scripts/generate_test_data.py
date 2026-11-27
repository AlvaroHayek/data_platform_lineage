import json, uuid, boto3
from datetime import datetime, UTC

BUCKET = "datalake-dev-<AWS_ACCOUNT_ID>"
NUM_RECORDS = 1000

s3 = boto3.client("s3", region_name="eu-west-1")

records = [
    {
        "order_id": str(uuid.uuid4()),
        "customer_id": f"customer_{i % 100}",
        "total_amount": round(10.0 + (i % 500), 2),
        "domain": "commerce",
        "event_time": datetime.now(UTC).isoformat(),
        "status": "COMPLETED"
    }
    for i in range(NUM_RECORDS)
]

key = f"input/orders/batch_{datetime.now(UTC).strftime('%Y%m%d_%H%M%S')}.json"

s3.put_object(
    Bucket=BUCKET,
    Key=key,
    Body="\n".join(json.dumps(r) for r in records),
    ServerSideEncryption="AES256"
)

print(f"OK: {NUM_RECORDS} registros subidos a s3://{BUCKET}/{key}")
