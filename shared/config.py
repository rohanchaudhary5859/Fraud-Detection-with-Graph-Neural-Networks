import os
from pathlib import Path


def get_env(name: str, default: str | None = None) -> str:

    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


KAFKA_BOOTSTRAP_SERVERS: str = get_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TRANSACTIONS_TOPIC: str = get_env("KAFKA_TRANSACTIONS_TOPIC", "transactions")

NEO4J_URI: str = get_env("NEO4J_URI", "bolt://localhost:7687")
NEO4J_USER: str = get_env("NEO4J_USER", "neo4j")
NEO4J_PASSWORD: str = get_env("NEO4J_PASSWORD", "testpassword")

MODEL_DIR: Path = Path(get_env("MODEL_DIR", "./models"))
MODEL_PATH: Path = Path(get_env("MODEL_PATH", str(MODEL_DIR / "gnn_model.pt")))

MODEL_DIR.mkdir(parents=True, exist_ok=True)


