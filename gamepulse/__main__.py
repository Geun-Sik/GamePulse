import argparse
import json
import os
import time

from .events import TOPIC, fixture, validate


def send(bootstrap, seed, duplicate):
    from confluent_kafka import KafkaError, KafkaException, Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    try:
        admin.create_topics([NewTopic(TOPIC, 1, 1)], operation_timeout=10)[TOPIC].result(15)
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True})
    errors = []
    def acknowledged(error, message):
        if error is not None:
            errors.append(str(error))

    events = list(fixture(seed))
    if duplicate:
        events = [events[-1]]
    for event in events:
        producer.produce(TOPIC, key=event["session_id"], value=json.dumps(event), on_delivery=acknowledged)
    remaining = producer.flush(20)
    if remaining or errors:
        raise RuntimeError(f"Kafka delivery incomplete: {remaining}, {errors}")
    print(f"sent={len(events)}", flush=True)


def archive(bootstrap, dsn, group, count, crash_offset):
    from confluent_kafka import Consumer
    import psycopg
    from psycopg.types.json import Jsonb

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": group,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    consumer.subscribe([TOPIC])
    processed = 0
    deadline = time.monotonic() + 45
    insert = """
        INSERT INTO raw.game_events
        (topic, kafka_partition, kafka_offset, event_id, session_id, event_ts, payload)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (topic, kafka_partition, kafka_offset) DO NOTHING
    """
    try:
        with psycopg.connect(dsn, connect_timeout=10) as connection:
            while processed < count:
                msg = consumer.poll(1)
                if msg is None:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"Archived {processed}/{count} requested messages")
                    continue
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                event = validate(json.loads(msg.value()))
                if msg.key() != event["session_id"].encode():
                    raise ValueError("Kafka key does not match session_id")
                with connection.transaction():
                    result = connection.execute(insert, (
                        msg.topic(), msg.partition(), msg.offset(), event["event_id"],
                        event["session_id"], event["event_ts"], Jsonb(event),
                    ))
                    inserted = result.rowcount
                print(f"db_committed offset={msg.offset()} inserted={inserted}", flush=True)
                if msg.offset() == crash_offset:
                    os._exit(42)
                consumer.commit(message=msg, asynchronous=False)
                processed += 1
                deadline = time.monotonic() + 45
    finally:
        consumer.close()


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    sender = sub.add_parser("send")
    sender.add_argument("--seed", type=int, default=42)
    sender.add_argument("--duplicate-completion", action="store_true")
    sink = sub.add_parser("archive")
    sink.add_argument("--group", default="gamepulse-archive-v1")
    sink.add_argument("--count", type=int, default=3)
    sink.add_argument("--crash-offset", type=int)
    args = parser.parse_args()
    bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    if args.command == "send":
        send(bootstrap, args.seed, args.duplicate_completion)
    elif args.count < 1:
        parser.error("--count must be positive")
    else:
        archive(bootstrap, os.environ["DATABASE_URL"], args.group, args.count, args.crash_offset)


if __name__ == "__main__":
    main()
