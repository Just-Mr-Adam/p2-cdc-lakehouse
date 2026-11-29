import io
import json
from datetime import datetime, timezone
import pandas as pd
from kafka import KafkaConsumer
from minio import Minio

KAFKA_BOOTSTRAP = "kafka:29092"
KAFKA_TOPIC = "dbserver1.public.accounts"
MINIO_ENDPOINT = "minio:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "password123"
BUCKET_NAME = "lakehouse"
OBJECT_NAME = "accounts_scd2/history.parquet"

consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP,
    auto_offset_reset="earliest",
    consumer_timeout_ms=3000,
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

scd2_rows = []

for msg in consumer:
    payload = msg.value.get("payload", {})
    op = payload.get("op")
    after = payload.get("after")
    ts_ms = payload.get("ts_ms")
    event_time = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

    if op in ("r", "c", "u") and after:
        acc_id = after["account_id"]
        for row in scd2_rows:
            if row["account_id"] == acc_id and row["is_current"]:
                row["valid_to"] = event_time
                row["is_current"] = False

        scd2_rows.append({
            "account_id": acc_id,
            "owner_name": after["owner_name"],
            "city": after["city"],
            "status": after["status"],
            "valid_from": event_time,
            "valid_to": None,
            "is_current": True,
        })

consumer.close()

df = pd.DataFrame(scd2_rows)
print("\n=== Итоговая таблица SCD Type 2 ===")
print(df.to_string(index=False))

client = Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS_KEY, secret_key=MINIO_SECRET_KEY, secure=False)
if not client.bucket_exists(BUCKET_NAME):
    client.make_bucket(BUCKET_NAME)

parquet_buffer = io.BytesIO()
df.to_parquet(parquet_buffer, index=False)
parquet_buffer.seek(0)

client.put_object(
    BUCKET_NAME,
    OBJECT_NAME,
    data=parquet_buffer,
    length=parquet_buffer.getbuffer().nbytes,
    content_type="application/octet-stream",
)
print(f"\nФайл успешно загружен в MinIO: s3://{BUCKET_NAME}/{OBJECT_NAME}")
