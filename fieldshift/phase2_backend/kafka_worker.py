"""One local publisher per SQLite-backed Fieldshift server."""
import logging
import sqlite3
import threading
from contextlib import closing

from phase2_backend.audit_log import failure
from phase2_backend.kafka_lab import completed_runs, publish

_FORWARD_LOCK = threading.Lock()


def initialize(path, checkpoint):
    with _FORWARD_LOCK:
        if not checkpoint.exists():
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
                latest = db.execute("SELECT coalesce(max(id), 0) FROM workflow_runs").fetchone()[0]
            checkpoint.write_text(str(latest))


def forward(path, checkpoint):
    with _FORWARD_LOCK:
        if not checkpoint.exists():
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
                latest = db.execute("SELECT coalesce(max(id), 0) FROM workflow_runs").fetchone()[0]
            checkpoint.write_text(str(latest))
            return 0
        runs = completed_runs(path, int(checkpoint.read_text()), limit=100)
        if runs:
            publish(runs)
            tmp = checkpoint.with_name(checkpoint.name + ".tmp")
            tmp.write_text(str(runs[-1]["run_id"]))
            tmp.replace(checkpoint)
        return len(runs)


def watch(path, checkpoint, stop):
    while not stop.wait(3):
        try:
            forward(path, checkpoint)
        except Exception as exc:
            failure("Kafka producer", exc)
            logging.exception("Kafka publishing failed. Retrying from saved run ID.")


def audit_loop(stop):
    from phase2_backend.kafka_lab import consume, ensure_topic
    from phase2_backend.audit_log import logger

    while not stop.is_set():
        try:
            for name in ("errors", "workflow", "kafka"):
                logger(name)
            ensure_topic()
            consume("fieldshift-audit", stop)
        except Exception as exc:
            failure("Kafka consumer", exc)
            logging.exception("Retrying audit consumer")
            stop.wait(5)
