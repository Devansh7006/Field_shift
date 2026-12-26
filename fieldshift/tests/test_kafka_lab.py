import sqlite3

from phase2_backend.kafka_lab import completed_runs


def test_completed_runs(tmp_path):
    path = tmp_path / "lab.db"
    with sqlite3.connect(path) as db:
        db.executescript("""
            CREATE TABLE workflow_runs(id, farmer_id, trigger_type, started_utc,
                                       duration_ms, status, node_states_json);
            INSERT INTO workflow_runs VALUES
              (1,'a','manual','t',2,'completed','{}'),
              (2,'b','manual','t',3,'failed',NULL),
              (3,'c','scheduled','t',NULL,'completed','{}');
        """)
    db.close()
    assert completed_runs(path, 1) == [
        dict(run_id=2, farmer_id='b', trigger_type='manual', started_utc='t', duration_ms=3, status='failed', nodes={}),
        dict(run_id=3, farmer_id="c", trigger_type="scheduled", started_utc="t",
             duration_ms=None, status='completed', nodes={})
    ]


def test_live_worker_retries_without_replaying_history(tmp_path, monkeypatch):
    import pytest
    from phase2_backend import kafka_worker

    path = tmp_path / "test.db"
    offset = tmp_path / "checkpoint"
    with sqlite3.connect(path) as db:
        db.executescript("""
            CREATE TABLE workflow_runs(id, farmer_id, trigger_type, started_utc,
                                       duration_ms, status,node_states_json);
            INSERT INTO workflow_runs VALUES (1,'a','manual','t',2,'completed',NULL);
        """)
        kafka_worker.initialize(path, offset)
        db.execute("INSERT INTO workflow_runs VALUES (2,'b','manual','t',1,'completed',NULL)")
    db.close()

    def unavailable(rows):
        raise RuntimeError("offline")

    monkeypatch.setattr(kafka_worker, "publish", unavailable)
    with pytest.raises(RuntimeError):
        kafka_worker.forward(path, offset)
    assert offset.read_text() == "1"
    seen = []
    monkeypatch.setattr(kafka_worker, "publish", seen.extend)
    kafka_worker.initialize(path, offset)
    kafka_worker.forward(path, offset)
    kafka_worker.forward(path, offset)
    assert [row["run_id"] for row in seen] == [2]


def test_logs_rotate_and_reject_invalid_input(tmp_path, monkeypatch):
    from phase2_backend import audit_log

    monkeypatch.setenv("FIELDSHIFT_LOG_DIR", str(tmp_path))
    audit_log.logger.cache_clear()
    try:
        audit_log.write_event(b'{"run_id":12,"nodes":{"agent2_predict":{"status":"error","output":"secret"}}}', 0, 1)
        audit_log.write_event(b"invalid secret", 0, 2)
        errors = (tmp_path / "errors.log").read_text()
        assert "agent2_predict" in errors and "invalid event" in errors
        assert "secret" not in errors
        handler = audit_log.logger("workflow").handlers[0]
        assert handler.backupCount == 30 and handler.utc
        handler.rolloverAt = 1
        audit_log.write_event(b'{"run_id":13}', 1, 3)
        archived = next(tmp_path.glob("workflow.log.*")).read_text()
        assert "agent2_predict" in archived and "secret" not in archived
        assert '"run_id": 13' in (tmp_path / "workflow.log").read_text()
    finally:
        for name in ("workflow", "errors"):
            audit_log.logger(name).handlers[0].close()
        audit_log.logger.cache_clear()


def test_disk_failure_prevents_commit(monkeypatch):
    from unittest.mock import Mock
    import pytest
    from phase2_backend import kafka_lab

    consumer = Mock()
    consumer.poll.return_value.error.return_value = None
    monkeypatch.setattr(kafka_lab, "Consumer", lambda config: consumer)
    monkeypatch.setattr(kafka_lab, "logger", Mock())
    monkeypatch.setattr(kafka_lab, "write_event", Mock(side_effect=OSError("disk full")))
    with pytest.raises(OSError):
        kafka_lab.consume("test")
    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()


def test_orchestrator_places_kafka_after_agent3_and_audits(tmp_path, monkeypatch):
    from phase2_backend import kafka_lab, kafka_worker
    from phase2_backend.orchestrator import MultiAgentOrchestrator

    node_ids = [n["id"] for n in MultiAgentOrchestrator.NODE_DEFS]
    assert node_ids.index("kafka") == node_ids.index("agent4_ollama") + 1

    orch = MultiAgentOrchestrator()

    # 1. Standby mode when FIELDSHIFT_KAFKA != 1
    monkeypatch.delenv("FIELDSHIFT_KAFKA", raising=False)
    standby = orch._run_kafka_audit(42, "FRM_MRT_DAURALA_01", {"overall_integrity": "VERIFIED"})
    assert standby["status"] == "ok"
    assert standby["mode"] == "audit_standby"
    assert standby["role"] == "Auditing & Logging"
    assert standby["topic"] == "fieldshift.workflow.completed.v1"

    # 2. Live Kafka mode when FIELDSHIFT_KAFKA=1
    monkeypatch.setenv("FIELDSHIFT_KAFKA", "1")
    monkeypatch.setattr(kafka_lab, "ensure_topic", lambda: None)
    monkeypatch.setattr(kafka_worker, "forward", lambda path, cp: 1)
    live = orch._run_kafka_audit(42, "FRM_MRT_DAURALA_01", {"overall_integrity": "VERIFIED"})
    assert live["status"] == "ok"
    assert live["mode"] == "kafka_live"
    assert live["published_runs"] == 1
    assert "logs/workflow.log" in live["audit_logs"]

    # 3. Degraded mode logs error without raising when broker fails
    monkeypatch.setenv("FIELDSHIFT_LOG_DIR", str(tmp_path))
    monkeypatch.setattr(kafka_lab, "ensure_topic", lambda: (_ for _ in ()).throw(RuntimeError("broker down")))
    degraded = orch._run_kafka_audit(42, "FRM_MRT_DAURALA_01", {"overall_integrity": "VERIFIED"})
    assert degraded["status"] == "degraded"
    assert degraded["mode"] == "kafka_unavailable"
    assert degraded["error"] == "RuntimeError"


def test_orchestrator_finalizes_auditing_run_with_kafka_before_publish(tmp_path, monkeypatch):
    from contextlib import contextmanager
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from phase2_backend import database, kafka_lab, kafka_worker, orchestrator as orch_mod
    from phase2_backend.models import WorkflowRun

    db_path = tmp_path / "audit_order.db"
    tmp_engine = create_engine(f"sqlite:///{db_path}")
    WorkflowRun.__table__.create(tmp_engine)
    TmpSession = sessionmaker(bind=tmp_engine)

    @contextmanager
    def _tmp_session():
        s = TmpSession()
        try:
            yield s
        finally:
            s.close()

    monkeypatch.setattr(database, "engine", tmp_engine)
    monkeypatch.setattr(orch_mod, "get_db_session", _tmp_session)

    orch = orch_mod.MultiAgentOrchestrator()
    run_id = orch._log_workflow_run(
        farmer_id="FRM_MRT_DAURALA_01",
        trigger_type="manual",
        priority="normal",
        status="auditing",
        started_utc="2026-12-27T00:00:00+00:00",
        duration_ms=123.4,
        prediction=None,
        rotations=None,
        ai_advice=None,
        main_audit={"overall_integrity": "VERIFIED"},
        node_states={"agent4_ollama": {"status": "success", "latency_ms": 50.0}},
    )
    assert kafka_lab.completed_runs(db_path, 0) == []

    captured = []
    monkeypatch.setenv("FIELDSHIFT_KAFKA", "1")
    monkeypatch.setattr(kafka_lab, "ensure_topic", lambda: None)
    monkeypatch.setattr(
        kafka_worker,
        "forward",
        lambda path, cp: len(captured.extend(kafka_lab.completed_runs(path, 0)) or captured),
    )

    live = orch._run_kafka_audit(
        run_id,
        "FRM_MRT_DAURALA_01",
        {"overall_integrity": "VERIFIED"},
        final_status="completed",
    )
    assert live["status"] == "ok"
    assert live["published_runs"] == 1
    assert len(captured) == 1
    assert captured[0]["status"] == "completed"
    assert "kafka" in captured[0]["nodes"]
    tmp_engine.dispose()

