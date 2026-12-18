import json
import logging
import os
import random
import uuid
from datetime import datetime, timezone
from typing import Optional

from confluent_kafka import Producer
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("producer")

BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
TX_TOPIC = os.environ.get("TX_TOPIC", "financial-transactions")

producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "acks": "all",
    "enable.idempotence": True,
    "retries": 5,
})

app = FastAPI(title="Financial Event Producer")


class TransactionEvent(BaseModel):
    event_id: Optional[str] = None
    account_id: str
    event_type: str  # DEPOSIT, WITHDRAWAL, TRANSFER, STATUS_CHANGE
    amount: float
    timestamp: Optional[str] = None


class BatchRequest(BaseModel):
    count: int = 20
    accounts: int = 5


class RawEventRequest(BaseModel):
    key: Optional[str] = "BAD-ACCOUNT"
    payload: str


def send_to_kafka(topic: str, key: str, value: bytes) -> dict:
    result = {}

    def on_delivery(err, msg):
        if err is not None:
            result["error"] = str(err)
        else:
            result["topic"] = msg.topic()
            result["partition"] = msg.partition()
            result["offset"] = msg.offset()

    producer.produce(topic=topic, key=key.encode("utf-8"), value=value, callback=on_delivery)
    producer.flush(timeout=10)

    if "error" in result:
        raise RuntimeError(result["error"])
    return result


@app.get("/health")
def health():
    return {"status": "ok", "service": "producer"}


@app.post("/transactions")
def create_transaction(tx: TransactionEvent):
    event = {
        "event_id": tx.event_id or str(uuid.uuid4()),
        "account_id": tx.account_id,
        "event_type": tx.event_type.upper(),
        "amount": tx.amount,
        "timestamp": tx.timestamp or datetime.now(timezone.utc).isoformat(),
    }
    try:
        meta = send_to_kafka(TX_TOPIC, event["account_id"], json.dumps(event).encode("utf-8"))
        logger.info(json.dumps({
            "service": "producer",
            "status": "PRODUCED",
            "event_id": event["event_id"],
            "account_id": event["account_id"],
            **meta,
        }))
        return {"status": "acknowledged", "event": event, "kafka": meta}
    except Exception as e:
        logger.error(json.dumps({"service": "producer", "status": "ERROR", "error": str(e)}))
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/transactions/batch")
def create_batch(req: BatchRequest):
    sent = []
    event_types = ["DEPOSIT", "WITHDRAWAL", "TRANSFER"]
    for i in range(req.count):
        acc = f"ACC-{(i % req.accounts) + 1:03d}"
        ev_type = random.choice(event_types)
        amount = round(random.uniform(50.0, 15000.0), 2)
        event = {
            "event_id": str(uuid.uuid4()),
            "account_id": acc,
            "event_type": ev_type,
            "amount": amount,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        meta = send_to_kafka(TX_TOPIC, acc, json.dumps(event).encode("utf-8"))
        sent.append({"event_id": event["event_id"], "account_id": acc, **meta})
    return {"status": "acknowledged", "count": len(sent), "events": sent}


@app.post("/transactions/raw")
def create_raw(req: RawEventRequest):
    meta = send_to_kafka(TX_TOPIC, req.key or "RAW", req.payload.encode("utf-8"))
    logger.info(json.dumps({"service": "producer", "status": "PRODUCED_RAW", "key": req.key, **meta}))
    return {"status": "acknowledged", "kafka": meta}
