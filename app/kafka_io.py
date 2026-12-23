import json

from confluent_kafka import Producer

from app.config import BOOTSTRAP


def producer():
    return Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "enable.idempotence": True,
                     "message.timeout.ms": 10000})


def send_confirmed(client, topic, key, value):
    result = []
    client.produce(topic, key=key, value=json.dumps(value, ensure_ascii=True).encode("utf-8"),
                   on_delivery=lambda err, msg: result.append((err, msg)))
    remaining = client.flush(12)
    if remaining or not result or result[0][0] is not None:
        raise RuntimeError("Kafka delivery failed or was not confirmed")
    msg = result[0][1]
    return {"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset()}
