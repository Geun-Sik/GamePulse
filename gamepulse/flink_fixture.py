"""Deterministic local Flink test. Run only against a fresh test Kafka topic."""
import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from uuid import NAMESPACE_URL, uuid5

from confluent_kafka import Producer
from .events import TOPIC, validate

BASE = datetime(2026, 12, 18, 9, tzinfo=timezone.utc)


def event(session_name, kind, timestamp, version="2.0.0", device="android_low_end"):
    return validate({
        "schema_version": 1,
        "event_id": str(uuid5(NAMESPACE_URL, f"gamepulse/{session_name}/{kind}")),
        "session_id": str(uuid5(NAMESPACE_URL, f"gamepulse/{session_name}")),
        "event_type": kind,
        "event_ts": timestamp.isoformat().replace("+00:00", "Z"),
        "app_version": version,
        "device_family": device,
    })


def normal_events():
    for minute in (0, 1):
        t = BASE + timedelta(minutes=minute)
        for device, version, starts, completes in (
            ("android_low_end", "1.9.4", 120, 102),
            ("android_low_end", "2.0.0", 120, 30),
            ("ios", "1.9.4", 120, 102),
            ("ios", "2.0.0", 120, 102),
            ("android_mid", "1.9.4", 99, 84),
            ("android_mid", "2.0.0", 99, 10),
        ):
            for i in range(starts):
                key = f"{minute}/{device}/{version}/{i}"
                start = event(key, "tutorial_start", t + timedelta(seconds=5), version, device)
                complete = event(key, "tutorial_complete", t + timedelta(seconds=52), version, device)
                if i == 0:
                    # Kafka arrival order is intentionally different from event time.
                    yield complete
                    yield start
                    yield complete
                else:
                    yield start
                    if i < completes:
                        yield complete
    # Advance event time beyond both cohort timers. This is a real, non-tutorial
    # event on the same partition, so it advances the watermark but adds no counts.
    yield event("watermark", "session_start", BASE + timedelta(minutes=5))


def late_events():
    for i in range(30, 36):
        e = event(f"0/android_low_end/2.0.0/{i}", "tutorial_complete", BASE + timedelta(seconds=52))
        yield e
        if i == 30:
            yield e


def main():
    p = argparse.ArgumentParser()
    p.add_argument("phase", choices=("normal", "late"))
    args = p.parse_args()
    bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    try:
        admin.create_topics([NewTopic(TOPIC, 1, 1)], operation_timeout=10)[TOPIC].result(15)
    except KafkaException as e:
        if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise

    producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True})
    errors = []

    def ack(error, message):
        if error is not None:
            errors.append(str(error))

    events = list(normal_events() if args.phase == "normal" else late_events())
    for e in events:
        producer.produce(TOPIC, key=e["session_id"], value=json.dumps(e), on_delivery=ack)
    pending = producer.flush(30)
    if pending or errors:
        raise RuntimeError(f"Delivery incomplete: {pending}, {errors}")
    print(f"phase={args.phase} sent={len(events)}")


if __name__ == "__main__":
    main()
