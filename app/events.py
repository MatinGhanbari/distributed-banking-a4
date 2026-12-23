"""Validation and canonicalization for version 1 banking events."""

import hashlib
import json
from datetime import datetime
from uuid import UUID


class InvalidEvent(ValueError):
    pass


def validate_event(value: object, key: bytes | None) -> dict:
    if not isinstance(value, dict):
        raise InvalidEvent("event must be an object")
    required = {"schema_version", "event_id", "account_id", "type", "amount", "occurred_at"}
    if set(value) != required:
        raise InvalidEvent("event fields do not match schema")
    if type(value["schema_version"]) is not int or value["schema_version"] != 1:
        raise InvalidEvent("unsupported schema_version")
    try:
        event_id = str(UUID(value["event_id"]))
    except (ValueError, TypeError, AttributeError) as exc:
        raise InvalidEvent("event_id must be a UUID") from exc
    account_id = value["account_id"]
    if not isinstance(account_id, str) or not account_id.strip() or len(account_id) > 200 or "\0" in account_id:
        raise InvalidEvent("invalid account_id")
    try:
        account_key = account_id.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise InvalidEvent("account_id must be valid Unicode") from exc
    if key != account_key:
        raise InvalidEvent("Kafka key must equal UTF-8 account_id")
    if value["type"] not in ("deposit", "withdrawal"):
        raise InvalidEvent("invalid event type")
    if type(value["amount"]) is not int or not 0 < value["amount"] <= 9223372036854775807:
        raise InvalidEvent("amount must be a positive 64-bit integer")
    try:
        parsed = datetime.fromisoformat(value["occurred_at"].replace("Z", "+00:00"))
        if parsed.utcoffset() is None:
            raise ValueError("timezone missing")
    except (ValueError, TypeError, AttributeError) as exc:
        raise InvalidEvent("occurred_at must include a timezone") from exc
    return {**value, "event_id": event_id, "occurred_at": parsed.isoformat()}


def fingerprint(event: dict) -> str:
    payload = json.dumps(event, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()
