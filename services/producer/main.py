import json
import os
import random
import time
from datetime import datetime, timezone
from typing import Dict, Any

from kafka import KafkaProducer
from pydantic import BaseModel


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TRANSACTIONS_TOPIC", "transactions")


class TransactionEvent(BaseModel):
    transaction_id: str
    account_id: str
    device_id: str
    ip: str
    amount: float
    currency: str
    timestamp: str


def create_random_event(i: int) -> Dict[str, Any]:
    account_id = f"acct-{random.randint(1, 100)}"
    device_id = f"dev-{random.randint(1, 30)}"
    ip = f"192.168.{random.randint(0, 255)}.{random.randint(1, 254)}"
    amount = round(random.uniform(1.0, 2000.0), 2)
    currency = random.choice(["USD", "EUR", "INR"]) 
    ts = datetime.now(timezone.utc).isoformat()
    event = TransactionEvent(
        transaction_id=f"tx-{i}",
        account_id=account_id,
        device_id=device_id,
        ip=ip,
        amount=amount,
        currency=currency,
        timestamp=ts,
    )
    return event.model_dump()


def main() -> None:
    rate_per_sec = float(os.getenv("PRODUCER_RATE", "5"))
    sleep_sec = 1.0 / rate_per_sec if rate_per_sec > 0 else 0.0
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        linger_ms=20,
        acks="all",
        enable_idempotence=True,
        retries=20,
        max_in_flight_requests_per_connection=5,
    )
    print(f"Producing to {KAFKA_BOOTSTRAP} topic {TOPIC} at ~{rate_per_sec}/s")
    i = 0
    try:
        while True:
            payload = create_random_event(i)
            key = payload["account_id"]
            headers = [("schema", b"v1"), ("event_type", b"transaction")] 
            producer.send(TOPIC, key=key, value=payload, headers=headers)
            if i % 50 == 0:
                producer.flush()
            if i % 10 == 0:
                print(f"Produced {i} -> {payload['transaction_id']} key={key}")
            i += 1
            if sleep_sec:
                time.sleep(sleep_sec)
    except KeyboardInterrupt:
        print("Stopping producer...")
    finally:
        producer.flush()
        producer.close(5)


if __name__ == "__main__":
    main()


