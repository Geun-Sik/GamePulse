"""Export archived events to the dashboard as JSON, without mutating PostgreSQL."""
import json
import os

import psycopg


def main():
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=10) as conn:
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT payload, archived_at AT TIME ZONE 'UTC'
                FROM raw.game_events
                ORDER BY archived_at, topic, kafka_partition, kafka_offset
                LIMIT 100001
            """)
            result = []
            for payload, archived_at in cursor:
                if len(result) == 100000:
                    raise ValueError("Export exceeds dashboard limit; narrow your source dataset")
                result.append({**payload, "received_at": archived_at.isoformat() + "Z"})
            print(json.dumps(result, ensure_ascii=True))


if __name__ == "__main__":
    main()
