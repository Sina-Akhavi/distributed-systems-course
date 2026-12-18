import json
import logging
import os
import signal
import sys
import time
import uuid
from pathlib import Path

import psycopg2
from confluent_kafka import Consumer, Producer, KafkaError

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("analytics-consumer")

BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
TX_TOPIC = os.environ.get("TX_TOPIC", "financial-transactions")
DLQ_TOPIC = os.environ.get("DLQ_TOPIC", "financial-transactions-dlq")
GROUP_ID = os.environ.get("CONSUMER_GROUP", "analytics-group")
MAX_RETRIES = int(os.environ.get("MAX_RETRIES", "3"))
POD_NAME = os.environ.get("HOSTNAME", "analytics-local")

VALID_TYPES = {"DEPOSIT", "WITHDRAWAL", "TRANSFER", "STATUS_CHANGE"}
HEALTH_FILE = Path("/tmp/healthy")
running = True


def handle_sigterm(signum, frame):
    global running
    running = False


signal.signal(signal.SIGTERM, handle_sigterm)
signal.signal(signal.SIGINT, handle_sigterm)


def get_db_conn():
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def send_to_dlq(dlq_producer: Producer, msg, reason: str):
    dlq_payload = {
        "consumer_group": GROUP_ID,
        "pod": POD_NAME,
        "original_topic": msg.topic(),
        "partition": msg.partition(),
        "offset": msg.offset(),
        "error": reason,
        "raw_value": msg.value().decode("utf-8", errors="replace") if msg.value() else None,
        "failed_at": time.time(),
    }
    key = msg.key() if msg.key() else b"dlq"
    dlq_producer.produce(DLQ_TOPIC, key=key, value=json.dumps(dlq_payload).encode("utf-8"))
    dlq_producer.flush(timeout=10)
    logger.warning(json.dumps({
        "service": GROUP_ID,
        "pod": POD_NAME,
        "status": "SENT_TO_DLQ",
        "partition": msg.partition(),
        "offset": msg.offset(),
        "reason": reason,
    }))


def parse_and_validate(raw_bytes: bytes) -> dict:
    try:
        event = json.loads(raw_bytes.decode("utf-8"))
    except Exception as e:
        raise ValueError(f"Invalid JSON: {e}")

    if not isinstance(event, dict):
        raise ValueError("Payload must be a JSON object")

    for field in ("event_id", "account_id", "event_type", "amount"):
        if field not in event or event[field] is None:
            raise ValueError(f"Missing required field: {field}")

    try:
        uuid.UUID(str(event["event_id"]))
    except ValueError:
        raise ValueError(f"Invalid UUID for event_id: {event['event_id']}")

    if event["event_type"] not in VALID_TYPES:
        raise ValueError(f"Unsupported event_type: {event['event_type']}")

    try:
        amount = float(event["amount"])
    except (TypeError, ValueError):
        raise ValueError(f"Invalid amount: {event['amount']}")

    if amount <= 0:
        raise ValueError(f"Amount must be positive, got: {amount}")

    event["amount"] = amount
    return event


def process_event(conn, event: dict) -> str:
    delta = 0.0
    if event["event_type"] == "DEPOSIT":
        delta = event["amount"]
    elif event["event_type"] in ("WITHDRAWAL", "TRANSFER"):
        delta = -event["amount"]

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO processed_events (event_id, consumer_group)
            VALUES (%s, %s)
            ON CONFLICT (event_id, consumer_group) DO NOTHING
            """,
            (event["event_id"], GROUP_ID),
        )
        if cur.rowcount == 0:
            conn.commit()
            return "DUPLICATE_SKIPPED"

        cur.execute(
            """
            INSERT INTO account_balances (account_id, balance, tx_count, updated_at)
            VALUES (%s, %s, 1, NOW())
            ON CONFLICT (account_id) DO UPDATE
            SET balance = account_balances.balance + EXCLUDED.balance,
                tx_count = account_balances.tx_count + 1,
                updated_at = NOW()
            """,
            (event["account_id"], delta),
        )
    conn.commit()
    return "PROCESSED"


def main():
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    dlq_producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS, "acks": "all"})
    consumer.subscribe([TX_TOPIC])

    conn = get_db_conn()
    logger.info(json.dumps({"service": GROUP_ID, "pod": POD_NAME, "status": "STARTED"}))

    try:
        while running:
            HEALTH_FILE.touch()
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error(json.dumps({"service": GROUP_ID, "status": "KAFKA_ERROR", "error": str(msg.error())}))
                continue

            # 1. Permanent validation errors -> straight to DLQ (no retry loop)
            try:
                event = parse_and_validate(msg.value())
            except ValueError as ve:
                send_to_dlq(dlq_producer, msg, str(ve))
                consumer.commit(message=msg, asynchronous=False)
                continue

            # 2. Transient errors -> retry with exponential backoff, then DLQ
            for attempt in range(1, MAX_RETRIES + 1):
                try:
                    if conn.closed:
                        conn = get_db_conn()
                    status = process_event(conn, event)
                    consumer.commit(message=msg, asynchronous=False)
                    logger.info(json.dumps({
                        "service": GROUP_ID,
                        "pod": POD_NAME,
                        "status": status,
                        "event_id": event["event_id"],
                        "account_id": event["account_id"],
                        "event_type": event["event_type"],
                        "amount": event["amount"],
                        "partition": msg.partition(),
                        "offset": msg.offset(),
                    }))
                    break
                except Exception as e:
                    try:
                        conn.rollback()
                    except Exception:
                        conn = get_db_conn()
                    logger.error(json.dumps({
                        "service": GROUP_ID,
                        "pod": POD_NAME,
                        "status": "RETRY",
                        "attempt": attempt,
                        "error": str(e),
                    }))
                    if attempt == MAX_RETRIES:
                        send_to_dlq(dlq_producer, msg, f"Max retries exceeded: {e}")
                        consumer.commit(message=msg, asynchronous=False)
                    else:
                        time.sleep(2 ** (attempt - 1))
    finally:
        consumer.close()
        if conn and not conn.closed:
            conn.close()
        logger.info(json.dumps({"service": GROUP_ID, "pod": POD_NAME, "status": "STOPPED"}))


if __name__ == "__main__":
    main()
