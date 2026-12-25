"""Rotating backend audit files. Only log selected workflow metadata."""
import json
import logging
import os
import time
from functools import lru_cache
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class AuditFile(TimedRotatingFileHandler):
    def doRollover(self):
        # Windows gmtime() fails with OSError(EINVAL) when rolloverAt - interval < 0.
        if self.rolloverAt < self.interval:
            self.rolloverAt = self.interval
        super().doRollover()

    def handleError(self, record):
        # Propagate disk errors so Kafka does not commit an unwritten record.
        raise


@lru_cache
def logger(name):
    directory = Path(os.getenv("FIELDSHIFT_LOG_DIR", ROOT / "logs"))
    directory.mkdir(parents=True, exist_ok=True)
    handler = AuditFile(directory / f"{name}.log", when="midnight", utc=True,
                        backupCount=30, encoding="utf-8")
    formatter = logging.Formatter("%(asctime)sZ %(levelname)s %(message)s",
                                  datefmt="%Y-%m-%dT%H:%M:%S")
    formatter.converter = time.gmtime
    handler.setFormatter(formatter)
    log = logging.Logger(name, level=logging.INFO)
    log.addHandler(handler)
    return log


def failure(stage, exc):
    try:
        logger("errors").error("%s error_type=%s", stage, type(exc).__name__)
    except OSError:
        logging.exception("Audit file unavailable")


def write_event(payload, partition, offset):
    location = f"partition={partition} offset={offset}"
    try:
        run = json.loads(payload or b"")
        if not isinstance(run, dict) or not isinstance(run.get("run_id"), int):
            raise ValueError
        nodes = run.get("nodes", {})
        if not isinstance(nodes, dict) or not all(isinstance(n, dict) for n in nodes.values()):
            raise ValueError
    except (ValueError, RecursionError):
        logger("errors").error("invalid event %s", location)
        return
    metadata = {key: run.get(key) for key in ("run_id", "trigger_type", "started_utc", "duration_ms")}
    status = run.get("status", "completed")
    lines = [f"{location} {json.dumps(metadata)} status={json.dumps(status)}"]
    if status != "completed":
        logger("errors").error(lines[0])
    for name, node in nodes.items():
        detail = {"run_id": run["run_id"], "node": name, "status": node.get("status"),
                  "latency_ms": node.get("latency_ms")}
        line = json.dumps(detail)
        lines.append(line)
        if detail["status"] in ("error", "failed", "degraded"):
            logger("errors").warning(line)
    for line in lines:
        logger("workflow").info(line)
    print(lines[0], flush=True)
