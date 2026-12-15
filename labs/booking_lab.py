"""Учебный producer и SQLite-проекция для событий бронирования."""

import argparse
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

TOPIC = "booking.lifecycle.v1"
BOOTSTRAP = "127.0.0.1:19092"
SCHEMA = """
CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY,
    booking_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    hotel_id TEXT NOT NULL,
    occurred_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS booking_state (
    booking_id TEXT PRIMARY KEY,
    booking_version INTEGER NOT NULL,
    status TEXT NOT NULL,
    hotel_id TEXT NOT NULL
);
"""


def read_events(path):
    with open(path, encoding="utf-8") as source:
        for line in source:
            if line.strip():
                yield json.loads(line)


def open_projection(path):
    db = sqlite3.connect(path)
    db.executescript(SCHEMA)
    return db


def apply_event(db, event):
    """Фиксирует дедупликацию и новое состояние в одной транзакции."""
    occurred_at = datetime.fromisoformat(event["occurredAt"].replace("Z", "+00:00"))
    if occurred_at.tzinfo is None:
        raise ValueError("occurredAt must include a time zone")
    occurred_at_utc = occurred_at.astimezone(timezone.utc).isoformat()
    with db:
        inserted = db.execute(
            """
            INSERT INTO processed_events
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(event_id) DO NOTHING
            """,
            (
                event["eventId"],
                event["bookingId"],
                event["eventType"],
                event["hotelId"],
                occurred_at_utc,
            ),
        ).rowcount
        if not inserted:
            return "duplicate"

        updated = db.execute(
            """
            INSERT INTO booking_state VALUES (?, ?, ?, ?)
            ON CONFLICT(booking_id) DO UPDATE SET
                booking_version = excluded.booking_version,
                status = excluded.status,
                hotel_id = excluded.hotel_id
            WHERE excluded.booking_version > booking_state.booking_version
            """,
            (
                event["bookingId"],
                event["bookingVersion"],
                event["status"],
                event["hotelId"],
            ),
        ).rowcount
        return "applied" if updated else "history-only"


def show_projection(db):
    print("Текущее состояние")
    for row in db.execute("SELECT * FROM booking_state ORDER BY booking_id"):
        print(*row)
    print("Число уникальных подтверждений по часу UTC и отелю")
    for row in db.execute(
        """
        SELECT strftime('%Y-%m-%dT%H:00Z', occurred_at) AS hour,
               hotel_id, count(*)
        FROM processed_events
        WHERE event_type = 'BookingConfirmed'
        GROUP BY hour, hotel_id
        ORDER BY hour, hotel_id
        """
    ):
        print(*row)


def produce(args):
    from confluent_kafka import Producer

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "partitioner": "murmur2_random",
        "delivery.timeout.ms": 30000,
    })
    errors = []

    def on_delivery(error, message):
        if error is not None:
            errors.append(str(error))
            return
        print(
            f"{message.key().decode()} partition={message.partition()} "
            f"offset={message.offset()}"
        )

    for event in read_events(args.file):
        producer.produce(
            args.topic,
            key=event["bookingId"].encode(),
            value=json.dumps(event, ensure_ascii=False).encode(),
            on_delivery=on_delivery,
        )
        producer.poll(0)

    pending = producer.flush(35)
    if errors or pending:
        raise RuntimeError(f"Unconfirmed records: {pending}, errors: {errors}")


def consume(args):
    from confluent_kafka import Consumer, KafkaException

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    try:
        consumer.subscribe([args.topic])
        with closing(open_projection(args.db)) as db:
            while True:
                message = consumer.poll(1.0)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())
                event = json.loads(message.value())
                if message.key() != event["bookingId"].encode():
                    raise ValueError("Kafka key differs from bookingId")
                result = apply_event(db, event)
                print(
                    f"{result} {event['eventId']} "
                    f"partition={message.partition()} offset={message.offset()}",
                    flush=True,
                )
                if args.fail_after_db:
                    raise SystemExit("Учебный сбой после SQLite COMMIT, до Kafka commit")
                offsets = consumer.commit(message=message, asynchronous=False)
                for offset in offsets:
                    if offset.error is not None:
                        raise KafkaException(offset.error)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


def simulate(args):
    """Прогоняет ту же бизнес-логику локально без брокера."""
    events = list(read_events(args.file))
    if args.reverse:
        events.reverse()
    with closing(open_projection(args.db)) as db:
        for _ in range(args.times):
            for event in events:
                print(apply_event(db, event), event["eventId"])
        show_projection(db)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="action", required=True)

    producer = subparsers.add_parser("produce")
    producer.add_argument("--bootstrap", default=BOOTSTRAP)
    producer.add_argument("--topic", default=TOPIC)
    producer.add_argument("--file", type=Path, default=Path(__file__).with_name("events.jsonl"))

    consumer = subparsers.add_parser("consume")
    consumer.add_argument("--bootstrap", default=BOOTSTRAP)
    consumer.add_argument("--topic", default=TOPIC)
    consumer.add_argument("--group", default="booking-projection")
    consumer.add_argument("--db", default="projection.sqlite3")
    consumer.add_argument("--fail-after-db", action="store_true")

    show = subparsers.add_parser("show")
    show.add_argument("--db", default="projection.sqlite3")

    simulation = subparsers.add_parser("simulate")
    simulation.add_argument("--file", type=Path, default=Path(__file__).with_name("events.jsonl"))
    simulation.add_argument("--db", default=":memory:")
    simulation.add_argument("--times", type=int, default=2)
    simulation.add_argument("--reverse", action="store_true")

    args = parser.parse_args()
    if args.action == "show":
        with closing(open_projection(args.db)) as db:
            show_projection(db)
    else:
        {"produce": produce, "consume": consume, "simulate": simulate}[args.action](args)


if __name__ == "__main__":
    main()
