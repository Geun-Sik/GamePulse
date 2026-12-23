from datetime import datetime, timedelta, timezone
import random
import uuid

TOPIC = "game.events.v1"
TYPES = {"session_start", "tutorial_start", "tutorial_complete"}
FIELDS = {"schema_version", "event_id", "session_id", "event_type", "event_ts", "app_version", "device_family"}


def validate(event):
    if not isinstance(event, dict) or set(event) != FIELDS:
        raise ValueError("Unexpected event fields")
    if type(event["schema_version"]) is not int or event["schema_version"] != 1:
        raise ValueError("Unsupported schema version")
    if not all(isinstance(event[key], str) and event[key] for key in FIELDS - {"schema_version"}):
        raise ValueError("Expected nonempty string fields")
    for field in ("event_id", "session_id"):
        if str(uuid.UUID(event[field])) != event[field]:
            raise ValueError(f"{field} must be a canonical UUID")
    if event["event_type"] not in TYPES:
        raise ValueError("Unknown event type")
    if not event["event_ts"].endswith("Z"):
        raise ValueError("Expected a UTC timestamp ending in Z")
    datetime.fromisoformat(event["event_ts"])
    return event


def fixture(seed=42):
    rng = random.Random(seed)
    def next_id():
        return str(uuid.UUID(int=rng.getrandbits(128), version=4))

    session = next_id()
    start = datetime(2026, 12, 18, 9, 0, tzinfo=timezone.utc)
    for event_type, seconds in (("session_start", 0), ("tutorial_start", 5), ("tutorial_complete", 52)):
        yield validate({
            "schema_version": 1,
            "event_id": next_id(),
            "session_id": session,
            "event_type": event_type,
            "event_ts": (start + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z"),
            "app_version": "2.0.0",
            "device_family": "android_low_end",
        })
