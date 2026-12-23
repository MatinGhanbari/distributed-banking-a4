"""Synthetic records used only by the local experiment runner."""
import argparse
import base64
import binascii
import json
import time
import urllib.request
import uuid
from datetime import datetime, timezone

from confluent_kafka import Consumer, TopicPartition

from app.config import BOOTSTRAP, DLQ, TOPIC
from app.kafka_io import producer, send_confirmed


def make_event(run, index, same_account=False):
    return {"schema_version": 1, "event_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"{run}:{index}")),
            "account_id": f"{run}-account-{0 if same_account else index}", "type": "deposit",
            "amount": 100 + index, "occurred_at": "2026-01-01T00:00:00Z"}


def post(event):
    request = urllib.request.Request("http://localhost:8080/events", json.dumps(event).encode(),
                                     {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["send", "invalid", "recover"])
    parser.add_argument("run")
    parser.add_argument("--count", type=int, default=1)
    parser.add_argument("--same-account", action="store_true")
    parser.add_argument("--duplicate", action="store_true")
    parser.add_argument("--delay", type=float, default=0)
    args = parser.parse_args()
    if args.mode == "send":
        for i in range(args.count):
            event = make_event(args.run, i, args.same_account)
            result = post(event)
            print(json.dumps({"event": event, "kafka": result}), flush=True)
            if args.duplicate:
                print(json.dumps({"event": event, "kafka": post(event)}), flush=True)
            if args.delay:
                time.sleep(args.delay)
    elif args.mode == "invalid":
        event = make_event(args.run, 0)
        event["amount"] = -1
        print(json.dumps({"event": event, "kafka": send_confirmed(producer(), TOPIC,
              event["account_id"].encode(), event)}), flush=True)
    else:
        event = make_event(args.run, 0)
        consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"inspect-{uuid.uuid4()}",
                             "enable.auto.commit": False, "auto.offset.reset": "earliest"})
        try:
            consumer.assign([TopicPartition(DLQ, i, 0) for i in range(3)])
            found = set()
            deadline = time.monotonic() + 40
            while time.monotonic() < deadline and len(found) < 2:
                msg = consumer.poll(1)
                if msg is None:
                    continue
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                try:
                    envelope = json.loads(msg.value())
                    raw = json.loads(base64.b64decode(envelope["value_base64"], validate=True))
                    if not isinstance(raw, dict) or envelope.get("group") not in ("analytics", "fraud"):
                        continue
                except (ValueError, TypeError, KeyError, binascii.Error, RecursionError):
                    continue
                if raw.get("event_id") == event["event_id"]:
                    found.add(envelope["group"])
                    print(json.dumps({"dlq": envelope}), flush=True)
            if found != {"analytics", "fraud"}:
                raise RuntimeError(f"missing DLQ records: {found}")
        finally:
            consumer.close()
        print(json.dumps({"recovered": post(event)}), flush=True)


if __name__ == "__main__":
    main()
