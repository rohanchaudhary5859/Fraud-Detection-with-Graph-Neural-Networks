import json
import os
from typing import Any

from kafka import KafkaConsumer, KafkaProducer
from neo4j import GraphDatabase, Driver


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TRANSACTIONS_TOPIC", "transactions")

NEO4J_URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "testpassword")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "transactions_dlq")


def upsert_transaction(tx, event: dict[str, Any]) -> None:
    query = """
    MERGE (a:Account {id: $account_id})
    MERGE (d:Device {id: $device_id})
    MERGE (ip:IP {address: $ip})
    MERGE (t:Transaction {id: $transaction_id})
      ON CREATE SET t.amount = $amount, t.currency = $currency, t.timestamp = datetime($timestamp)
      ON MATCH SET  t.amount = $amount, t.currency = $currency, t.timestamp = datetime($timestamp)
    MERGE (a)-[:USES_DEVICE]->(d)
    MERGE (a)-[:USED_IP]->(ip)
    MERGE (a)-[:INITIATED]->(t)
    MERGE (t)-[:FROM_IP]->(ip)
    MERGE (t)-[:ON_DEVICE]->(d)
    """
    tx.run(query, **event)


def ensure_constraints(driver: Driver) -> None:
    statements = [
        "CREATE CONSTRAINT account_id IF NOT EXISTS FOR (a:Account) REQUIRE a.id IS UNIQUE",
        "CREATE CONSTRAINT device_id IF NOT EXISTS FOR (d:Device) REQUIRE d.id IS UNIQUE",
        "CREATE CONSTRAINT ip_addr IF NOT EXISTS FOR (i:IP) REQUIRE i.address IS UNIQUE",
        "CREATE CONSTRAINT tx_id IF NOT EXISTS FOR (t:Transaction) REQUIRE t.id IS UNIQUE",
    ]
    with driver.session() as session:
        for stmt in statements:
            session.run(stmt)


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        group_id="neo4j-sink",
    )
    dlq = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
    )

    driver: Driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))
    print(f"Consuming from {KAFKA_BOOTSTRAP} topic {TOPIC} -> Neo4j {NEO4J_URI}")

    try:
        ensure_constraints(driver)
        batch: list[dict[str, Any]] = []
        with driver.session() as session:
            for message in consumer:
                event = message.value
                batch.append(event)
                if len(batch) < int(os.getenv("SINK_BATCH_SIZE", "50")):
                    continue
                try:
                    def write_batch(tx):
                        for e in batch:
                            upsert_transaction(tx, e)
                    session.execute_write(write_batch)
                except Exception as e:
                    for e_item in batch:
                        try:
                            dlq.send(DLQ_TOPIC, key=e_item.get("account_id", ""), value={"error": str(e), "event": e_item})
                        except Exception:
                            pass
                finally:
                    batch.clear()
    except KeyboardInterrupt:
        print("Stopping sink...")
    finally:
        driver.close()


if __name__ == "__main__":
    main()


