"""Replay completed Fieldshift runs on a local Kafka broker."""
import argparse
import json
import sqlite3
import threading

from contextlib import closing
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, Producer
from phase2_backend.audit_log import logger, write_event

DB = Path(__file__).resolve().parents[1] / "data/db/fieldshift.db"
TOPIC = "fieldshift.workflow.completed.v1"
CONFIG = {"bootstrap.servers": "localhost:9092", "broker.address.family": "v4",
          "allow.auto.create.topics": False}


def completed_runs(path, after, limit=-1):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute("""
            SELECT id AS run_id, farmer_id, trigger_type, started_utc, duration_ms, status, node_states_json
            FROM workflow_runs WHERE status IN ('completed','completed_with_errors','failed') AND id > ? ORDER BY id LIMIT ?
        """, (after, limit))
        runs = []
        for row in rows:
            run = dict(row)
            try:
                states = json.loads(run.pop("node_states_json") or "{}")
                run["nodes"] = {
                    name: {key: node.get(key) for key in ("status", "latency_ms")}
                    for name, node in states.items()
                }
            except (AttributeError, ValueError, TypeError):
                run["nodes"] = {"node_states": {"status": "error"}}
            runs.append(run)
        return runs


def produce(after):
    publish(completed_runs(DB, after))


def publish(runs):
    producer = Producer({**CONFIG, "enable.idempotence": True, "message.timeout.ms": 10000})
    errors = []

    def delivered(error, record):
        if error:
            errors.append(str(error))
        else:
            print(f"ACK partition={record.partition()} offset={record.offset()}")

    for run in runs:
        producer.produce(TOPIC, key=run["farmer_id"], value=json.dumps(run),
                         on_delivery=delivered)
        producer.poll(0)
    pending = producer.flush(15)
    if pending or errors:
        raise RuntimeError(f"{pending} pending, delivery errors {errors[:1]}")
    logger("kafka").info("Published %d records to %s", len(runs), TOPIC)
    print(f"Published {len(runs)} runs")
    if runs:
        print("Last run ID", runs[-1]["run_id"])


def ensure_topic():
    from confluent_kafka import KafkaError
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient(CONFIG)
    future = admin.create_topics([NewTopic(TOPIC, 3, 1)], request_timeout=8)[TOPIC]
    try:
        future.result()
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def consume(group, stop=None):
    stop = stop or threading.Event()
    logger("kafka").info("Subscribing group=%s topic=%s", group, TOPIC)
    consumer = Consumer({**CONFIG, "group.id": group, "auto.offset.reset": "earliest",
                         "enable.auto.commit": False})
    count = 0
    try:
        consumer.subscribe([TOPIC])
        while not stop.is_set():
            record = consumer.poll(1)
            if record is None:
                continue
            if record.error():
                raise KafkaException(record.error())
            write_event(record.value(), record.partition(), record.offset())
            count += 1
            consumer.commit(message=record, asynchronous=False)
    except KeyboardInterrupt:
        print(f"Processed {count} records")
    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("produce").add_argument("--after", type=int, default=0)
    reader = commands.add_parser("consume")
    reader.add_argument("role", choices=["audit"])
    reader.add_argument("--group", default="fieldshift-audit")
    args = parser.parse_args()
    if args.command == "produce":
        produce(args.after)
    else:
        consume(args.group)
