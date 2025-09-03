import os
from pathlib import Path
from typing import Optional

import torch
import redis
from fastapi import FastAPI
from pydantic import BaseModel


MODEL_PATH = Path(os.getenv("MODEL_PATH", "./models/gnn_model.pt"))
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))


class ScoreRequest(BaseModel):
    transaction_id: str
    account_id: str
    device_id: str
    ip: str
    amount: float
    currency: str | None = None


class ScoreResponse(BaseModel):
    transaction_id: str
    fraud_score: float
    model: Optional[str] = None


app = FastAPI(title="Fraud Detection API", version="0.2.0")
redis_client: redis.Redis | None = None


def load_model():
    if MODEL_PATH.exists():
        try:
            model = torch.jit.load(str(MODEL_PATH)) if MODEL_PATH.suffix == ".pt" else torch.load(str(MODEL_PATH))
            model.eval()
            return model
        except Exception:
            return None
    return None


model = load_model()


@app.on_event("startup")
def on_startup():
    global redis_client
    try:
        redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
        redis_client.ping()
    except Exception:
        redis_client = None


@app.get("/health")
def health():
    return {"status": "ok", "model": bool(model), "redis": bool(redis_client)}


@app.post("/score", response_model=ScoreResponse)
def score(req: ScoreRequest):
    # Pull online features if available
    acct_key = f"acct:{req.account_id}"
    acct_feats = {"sum_amount_24h": 0.0, "tx_count_24h": 0.0, "distinct_devices_24h": 0.0, "distinct_ips_24h": 0.0}
    if redis_client:
        try:
            hv = redis_client.hgetall(acct_key)
            if hv:
                acct_feats["sum_amount_24h"] = float(hv.get("sum_amount_24h", 0.0))
                acct_feats["tx_count_24h"] = float(hv.get("tx_count_24h", 0.0))
            acct_feats["distinct_devices_24h"] = float(redis_client.hlen(f"acct:{req.account_id}:devices") or 0)
            acct_feats["distinct_ips_24h"] = float(redis_client.hlen(f"acct:{req.account_id}:ips") or 0)
        except Exception:
            pass

    if model is None:
        # Fallback heuristic combining amount and feature stats
        amt = max(0.0, min(5000.0, req.amount))
        base = 1.0 / (1.0 + pow(2.71828, -(amt - 500.0) / 200.0))
        mult = 1.0 + 0.1 * acct_feats["distinct_devices_24h"] + 0.1 * acct_feats["distinct_ips_24h"]
        score = min(1.0, base * mult)
        return ScoreResponse(transaction_id=req.transaction_id, fraud_score=float(score), model="heuristic+features")

    # Placeholder: if a trained model is available, implement feature extraction and forward pass
    with torch.no_grad():
        # Placeholder tensor using amount and online features
        x = torch.tensor([[float(req.amount), acct_feats["tx_count_24h"], acct_feats["distinct_devices_24h"], acct_feats["distinct_ips_24h"]]], dtype=torch.float32)
        out = torch.sigmoid(x.mean() / 1000.0).item()
        return ScoreResponse(transaction_id=req.transaction_id, fraud_score=float(out), model="gnn")


