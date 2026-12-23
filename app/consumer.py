"""One-record-at-a-time processing: never advance past an unresolved offset."""
import base64
import json
import logging
import os
import signal
import sys
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

import psycopg
from confluent_kafka import Consumer, KafkaException

from app.config import BOOTSTRAP, DLQ, DSN, TOPIC
from app.events import InvalidEvent, fingerprint, validate_event
from app.kafka_io import producer, send_confirmed

GROUP = os.environ["CONSUMER_GROUP"]
POD = os.getenv("HOSTNAME", "local")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("consumer")


class Conflict(InvalidEvent):
    pass


def apply_event(conn, event, msg):
    digest = fingerprint(event)
    with conn.transaction():
        inserted = conn.execute("""INSERT INTO processed_events
            (consumer_group,event_id,fingerprint,account_id,event_type,amount,occurred_at,topic,partition_id,offset_id,pod)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING event_id""",
            (GROUP, event["event_id"], digest, event["account_id"], event["type"], event["amount"],
             datetime.fromisoformat(event["occurred_at"].replace("Z", "+00:00")),
             msg.topic(), msg.partition(), msg.offset(), POD)).fetchone()
        if not inserted:
            previous = conn.execute("SELECT fingerprint FROM processed_events WHERE consumer_group=%s AND event_id=%s",
                                    (GROUP, event["event_id"])).fetchone()
            if previous is None or previous[0] != digest:
                raise Conflict("event_id already used with different content")
            return "duplicate"
        if GROUP == "analytics":
            delta = event["amount"] if event["type"] == "deposit" else -event["amount"]
            conn.execute("""INSERT INTO analytics_totals(account_id,balance_delta,event_count) VALUES (%s,%s,1)
                ON CONFLICT(account_id) DO UPDATE SET balance_delta=analytics_totals.balance_delta+excluded.balance_delta,
                event_count=analytics_totals.event_count+1""", (event["account_id"], delta))
        elif GROUP == "fraud":
            conn.execute("INSERT INTO fraud_results(event_id,account_id,amount,flagged) VALUES (%s,%s,%s,%s)",
                         (event["event_id"], event["account_id"], event["amount"], event["amount"] >= 1000000))
        else:
            raise RuntimeError("unknown consumer group")
    return "processed"


def dlq_record(msg, reason):
    encode = lambda b: base64.b64encode(b).decode("ascii") if b is not None else None
    return {"group": GROUP, "topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset(),
            "reason": str(reason), "timestamp": datetime.now(timezone.utc).isoformat(),
            "key_base64": encode(msg.key()), "value_base64": encode(msg.value())}


def retry(action):
    for attempt in range(3):
        try:
            return action()
        except InvalidEvent:
            raise
        except Exception:
            log.exception("transient operation failed attempt=%s", attempt + 1)
            if attempt == 2:
                raise
            time.sleep(attempt + 1)


def process(msg, client, dlq):
    try:
        try:
            event = validate_event(json.loads(msg.value()), msg.key())
        except (ValueError, TypeError, UnicodeDecodeError, RecursionError) as exc:
            raise InvalidEvent(str(exc)) from exc
        def db_write():
            with psycopg.connect(DSN, autocommit=True, connect_timeout=5) as conn:
                return apply_event(conn, event, msg)
        outcome = retry(db_write)
    except InvalidEvent as exc:
        key = f"{GROUP}/{msg.topic()}/{msg.partition()}/{msg.offset()}".encode("utf-8")
        retry(lambda: send_confirmed(dlq, DLQ, key, dlq_record(msg, exc)))
        outcome = "dlq"
    # Do not poll another message if synchronous commit fails or any partition reports an error.
    committed = client.commit(message=msg, asynchronous=False)
    if any(part.error for part in committed):
        raise RuntimeError(f"offset commit failed: {committed}")
    log.info("pod=%s group=%s topic=%s partition=%s offset=%s outcome=%s", POD, GROUP,
             msg.topic(), msg.partition(), msg.offset(), outcome)


def main():
    if GROUP not in ("analytics", "fraud"):
        raise RuntimeError("CONSUMER_GROUP must be analytics or fraud")
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": GROUP,
                         "client.id": POD, "enable.auto.commit": False, "enable.auto.offset.store": False,
                         "auto.offset.reset": "earliest", "max.poll.interval.ms": 300000})
    dlq = producer()
    def assigned(c, partitions):
        log.info("pod=%s group=%s assigned=%s", POD, GROUP, partitions)
    def revoked(c, partitions):
        log.info("pod=%s group=%s revoked=%s", POD, GROUP, partitions)
    consumer.subscribe([TOPIC], on_assign=assigned, on_revoke=revoked)
    class Health(BaseHTTPRequestHandler):
        def do_GET(self):
            code = 404
            if self.path == "/ready":
                try:
                    with psycopg.connect(DSN, connect_timeout=2) as conn:
                        conn.execute("SELECT 1 FROM processed_events LIMIT 1")
                    meta = producer().list_topics(topic=TOPIC, timeout=2)
                    if meta.topics[TOPIC].error is not None:
                        raise RuntimeError("topic unavailable")
                    code = 200
                except Exception:
                    code = 503
            self.send_response(code)
            self.end_headers()
        def log_message(self, *_):
            pass
    threading.Thread(target=HTTPServer(("0.0.0.0", 8080), Health).serve_forever, daemon=True).start()
    stopping = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stopping.set())
    try:
        while not stopping.is_set():
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            process(msg, consumer, dlq)
    finally:
        consumer.close()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        log.exception("consumer stopped; unresolved offset will be retried after restart")
        sys.exit(1)
