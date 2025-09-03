import json
import os
from collections import defaultdict
from typing import Any

import redis
from kafka import KafkaConsumer


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TRANSACTIONS_TOPIC", "transactions")

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
EXP_SEC = int(os.getenv("FEATURE_TTL_SEC", "86400"))


def main() -> None:
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        group_id="feature-agg",
    )
    print("Starting feature aggregator -> Redis")

    for msg in consumer:
        ev: dict[str, Any] = msg.value
        acct = ev.get("account_id")
        device = ev.get("device_id")
        ip = ev.get("ip")
        amount = float(ev.get("amount", 0.0))

        # Per-account aggregates
        r.hincrbyfloat(f"acct:{acct}", "sum_amount_24h", amount)
        r.hincrby(f"acct:{acct}", "tx_count_24h", 1)
        r.expire(f"acct:{acct}", EXP_SEC)

        # Device/IP usage counts
        r.hincrby(f"device:{device}", "tx_count_24h", 1)
        r.expire(f"device:{device}", EXP_SEC)

        r.hincrby(f"ip:{ip}", "tx_count_24h", 1)
        r.expire(f"ip:{ip}", EXP_SEC)

        # Account distinct device/ip sets (approximate: store as hashes with TTL)
        r.hset(f"acct:{acct}:devices", device, 1)
        r.expire(f"acct:{acct}:devices", EXP_SEC)

        r.hset(f"acct:{acct}:ips", ip, 1)
        r.expire(f"acct:{acct}:ips", EXP_SEC)


