## Real-time Graph-based Fraud Detection (Kafka + Neo4j + PyTorch Geometric)

### Overview
This project is a from-scratch scaffold for an enterprise-grade, real-time fraud detection platform using a graph-native approach.

Components:
- Apache Kafka: event ingestion bus
- Neo4j: graph database for entities and relationships
- Redis: online feature store and counters
- PyTorch Geometric: Graph Neural Networks for training and inference
- FastAPI: online inference API
- Kafka UI: local management UI

### Prerequisites
- Docker and Docker Compose
- Python 3.10+

### Quick Start
1. Copy environment variables:
```bash
cp .env.example .env
```

2. Start infrastructure (Kafka, Neo4j, Redis, Kafka UI):
```bash
docker compose up -d
```

3. Run services locally (each in its own shell):
```bash
python -m venv .venv && . ./.venv/Scripts/activate  # Windows PowerShell may use .venv\Scripts\Activate.ps1
pip install -r services/producer/requirements.txt
pip install -r services/sink/requirements.txt
pip install -r services/feature_agg/requirements.txt
pip install -r services/api/requirements.txt
pip install -r services/trainer/requirements.txt  # optional, heavy
```

4. Produce sample transactions:
```bash
python services/producer/main.py
```

5. Run the Neo4j sink (consumer):
```bash
python services/sink/main.py
```

6. Start the feature aggregator (build Redis features):
```bash
python services/feature_agg/main.py
```

7. Start the inference API:
```bash
uvicorn services.api.main:app --reload --port 8000
```

8. Score a transaction (dummy if no model yet):
```bash
curl -X POST http://localhost:8000/score -H "Content-Type: application/json" -d '{
  "transaction_id": "tx-123",
  "account_id": "acct-1",
  "amount": 123.45,
  "ip": "1.2.3.4",
  "device_id": "dev-9"
}'
```

### Notes
- The trainer references PyG and Torch; installing on Windows may require a CUDA/CPU-specific wheel. Consider using WSL or a CUDA-enabled environment.
- The API uses Redis-backed online features and a fallback heuristic until a trained model is present at `MODEL_PATH`.


