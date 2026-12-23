from fastapi import FastAPI, HTTPException

from app.config import TOPIC
from app.events import InvalidEvent, validate_event
from app.kafka_io import producer, send_confirmed

app = FastAPI(title="Banking event producer")


@app.get("/ready")
def ready():
    try:
        metadata = producer().list_topics(topic=TOPIC, timeout=5)
        topic = metadata.topics.get(TOPIC)
        if topic is None or topic.error is not None or len(topic.partitions) != 3:
            raise RuntimeError("topic unavailable or not three partitions")
        return {"ready": True}
    except Exception as exc:
        raise HTTPException(503, "Kafka topic unavailable") from exc


@app.post("/events")
def create_event(event: dict):
    try:
        account = event.get("account_id")
        key = account.encode("utf-8") if isinstance(account, str) else None
        event = validate_event(event, key)
    except (InvalidEvent, UnicodeEncodeError) as exc:
        raise HTTPException(422, str(exc)) from exc
    try:
        return {"event_id": event["event_id"], **send_confirmed(producer(), TOPIC, key, event)}
    except Exception as exc:
        raise HTTPException(503, "Delivery not confirmed; retry with the same event_id") from exc
