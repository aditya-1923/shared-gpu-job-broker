from uuid import uuid4
from fastapi.testclient import TestClient
from app.main import app
from app.database import Base, engine
import pytest

client = TestClient(app)


@pytest.fixture(autouse=True)
def isolate_database():
    Base.metadata.drop_all(bind=engine)
    Base.metadata.create_all(bind=engine)
    yield


def submit(team="pytest", gpus=1, minutes=5, priority="normal"):
    return client.post("/api/jobs", json={"team": team, "gpus": gpus,
        "estimated_minutes": minutes, "priority": priority,
        "idempotency_key": f"pytest-{uuid4()}"})


def test_health():
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_submit_is_idempotent():
    key = f"pytest-idempotency-{uuid4()}"
    payload = {"team": "pytest", "gpus": 1, "estimated_minutes": 5,
        "priority": "normal", "idempotency_key": key}
    first, second = client.post("/api/jobs", json=payload), client.post("/api/jobs", json=payload)
    assert first.status_code == second.status_code == 201
    assert first.json()["duplicate"] is False
    assert second.json()["duplicate"] is True
    assert first.json()["job_id"] == second.json()["job_id"]


def test_invalid_gpu_request_rejected():
    payload = {"team": "pytest", "gpus": 3, "estimated_minutes": 5,
        "priority": "normal", "idempotency_key": f"invalid-{uuid4()}"}
    assert client.post("/api/jobs", json=payload).status_code == 422


def test_whitespace_team_rejected():
    payload = {"team": "   ", "gpus": 1, "estimated_minutes": 5,
        "priority": "normal", "idempotency_key": f"blank-{uuid4()}"}
    assert client.post("/api/jobs", json=payload).status_code == 422


def test_cancel_queued_job():
    from app.database import SessionLocal
    from app.main import get_clock
    from app.models import Job
    job_id = str(uuid4())
    with SessionLocal() as db:
        clock = get_clock(db)
        db.add(Job(job_id=job_id, idempotency_key=f"queued-cancel-{uuid4()}", team="cancel-test",
            gpus=1, estimated_minutes=30, priority="normal", status="queued", submitted_at=clock.current_time))
        db.commit()
    response = client.post(f"/api/jobs/{job_id}/cancel")
    assert response.status_code == 200
    assert response.json()["status"] == "cancelled"


def test_replay_reports_anomalies_and_team_metrics():
    response = client.post("/api/replay", json={"policy": "fair", "idle_timeout_minutes": 10})
    assert response.status_code == 200
    result = response.json()
    assert result["selected"]["accepted_jobs"] > 0
    assert result["selected"]["rejected_rows"] == 2
    assert result["comparison_policy"] == "priority_fifo"
    assert "vision" in result["selected"]["teams"]
    assert "wait_p95_minutes" in result["selected"]["teams"]["vision"]
    assert result["selected"]["max_concurrent_nodes"] <= 10
    teams = result["selected"]["teams"]
    assert sum(team["failed_jobs"] for team in teams.values()) == 31
    assert sum(team["cancelled_jobs"] for team in teams.values()) == 18


def test_cost_report_shape():
    response = client.get("/api/costs")
    assert response.status_code == 200
    payload = response.json()
    assert "total_cost" in payload
    assert "platform_idle_cost" in payload
    assert isinstance(payload["teams"], list)


def test_running_job_cancellation_preserves_execution_history():
    team = f"running-cancel-{uuid4().hex[:8]}"
    created = submit(team=team, gpus=1, minutes=120).json()
    # Allow the fake provider to launch, warm up, and schedule the job.
    for _ in range(20):
        current = client.get(f"/api/jobs/{created['job_id']}").json()
        if current["status"] == "running":
            break
        client.post("/api/simulation/advance", json={"minutes": 1})
    current = client.get(f"/api/jobs/{created['job_id']}").json()
    assert current["status"] == "running"
    cancelled = client.post(f"/api/jobs/{created['job_id']}/cancel")
    assert cancelled.status_code == 200
    details = client.get(f"/api/jobs/{created['job_id']}").json()
    assert details["status"] == "cancelled"
    assert details["runs"]
    assert details["runs"][-1]["outcome"] == "cancelled"
    assert details["runs"][-1]["finished_at"] is not None


def test_virtual_clock_and_provider_state_survive_new_database_session():
    from app.database import SessionLocal
    from app.models import ClockState, ProviderState
    from sqlalchemy import select
    client.get("/api/clock")
    submit(team="restart-check", gpus=1, minutes=30)
    with SessionLocal() as first_session:
        before = first_session.scalar(select(ClockState).order_by(ClockState.id).limit(1)).current_time
        provider = first_session.get(ProviderState, 1)
        provider_attempts = provider.launch_attempts if provider else 0
        assert provider_attempts > 0
    with SessionLocal() as restarted_session:
        after = restarted_session.scalar(select(ClockState).order_by(ClockState.id).limit(1)).current_time
        provider = restarted_session.get(ProviderState, 1)
        assert after == before
        assert (provider.launch_attempts if provider else 0) == provider_attempts


def test_cost_report_has_team_gpu_hours():
    response = client.get("/api/costs")
    assert response.status_code == 200
    for team in response.json()["teams"]:
        assert team["gpu_hours"] >= 0
        assert team["allocated_cost"] >= 0


def test_different_teams_do_not_share_a_node():
    team_a = f"tenant-a-{uuid4().hex[:6]}"
    team_b = f"tenant-b-{uuid4().hex[:6]}"
    job_a = submit(team=team_a, gpus=1, minutes=90).json()
    for _ in range(20):
        client.post("/api/simulation/advance", json={"minutes": 1})
        job_a = client.get(f"/api/jobs/{job_a['job_id']}").json()
        if job_a["status"] == "running":
            break
    assert job_a["status"] == "running"
    node_a = job_a["node_id"]

    job_b = submit(team=team_b, gpus=1, minutes=90).json()
    for _ in range(20):
        client.post("/api/simulation/advance", json={"minutes": 1})
        job_b = client.get(f"/api/jobs/{job_b['job_id']}").json()
        if job_b["status"] == "running":
            break
    assert job_b["status"] == "running"
    assert job_b["node_id"] != node_a


def test_fake_provider_capacity_burst_and_interruptible_rate():
    from datetime import datetime
    from app.scheduler import FakeGPUProvider, CapacityUnavailable
    provider = FakeGPUProvider()
    now = datetime(2025, 3, 3, 12, 0)
    for attempt in (41, 42):
        try:
            provider.launch_node("gpu-m", now, attempt)
            assert False, "Expected a temporary capacity failure"
        except CapacityUnavailable:
            pass
    node = provider.launch_node("gpu-m", now, 43, interruptible=True, tenant_team="research")
    assert node.hourly_rate == 4.5 * 0.35
    assert node.tenant_team == "research"
    assert node.interruptible is True


def test_same_team_jobs_can_share_a_node():
    team = f"shared-team-{uuid4().hex[:8]}"
    first = submit(team=team, gpus=2, minutes=90).json()
    second = submit(team=team, gpus=2, minutes=90).json()
    for _ in range(20):
        client.post("/api/simulation/advance", json={"minutes": 1})
        first = client.get(f"/api/jobs/{first['job_id']}").json()
        second = client.get(f"/api/jobs/{second['job_id']}").json()
        if first["status"] == second["status"] == "running":
            break
    assert first["status"] == second["status"] == "running"
    assert first["node_id"] == second["node_id"]


def test_interruptible_trace_scenario_applies_discount_and_evictions():
    from pathlib import Path
    from app.replay import replay_trace
    trace = str(Path(__file__).resolve().parents[2] / "data" / "01a_trace.csv")
    standard = replay_trace(trace, "fair", 10, False)
    interruptible = replay_trace(trace, "fair", 10, True)
    assert interruptible["interruptible_enabled"] is True
    assert interruptible["total_cost"] < standard["total_cost"]
    assert interruptible["max_concurrent_nodes"] <= 10
    assert sum(team["failed_jobs"] for team in interruptible["teams"].values()) == 31
    assert sum(team["cancelled_jobs"] for team in interruptible["teams"].values()) == 18


def test_live_scheduler_never_exceeds_ten_nodes():
    from datetime import timedelta
    from app.database import SessionLocal
    from app.main import get_clock, SCHEDULER
    from app.models import Job, Node
    from sqlalchemy import select, func
    with SessionLocal() as db:
        now = get_clock(db).current_time
        for index in range(10):
            db.add(Node(node_id=str(uuid4()), node_type="gpu-s", tenant_team=f"reserved-{index}",
                total_gpus=1, hourly_rate=1.0, status="provisioning", launched_at=now,
                provider_ready_at=now + timedelta(minutes=30), provider_will_fail=False))
        db.add(Job(job_id=str(uuid4()), idempotency_key=f"cap-{uuid4()}", team="waiting-capacity",
            gpus=1, estimated_minutes=30, priority="normal", status="queued", submitted_at=now))
        db.flush()
        SCHEDULER.tick(db, now)
        alive = db.scalar(select(func.count()).select_from(Node).where(Node.status.in_(["ready", "provisioning"])))
        assert alive == 10
        db.commit()


def test_queue_endpoint_orders_priority_classes():
    from app.database import SessionLocal
    from app.main import get_clock
    from app.models import Job
    with SessionLocal() as db:
        now = get_clock(db).current_time
        for priority in ("low", "normal", "high"):
            db.add(Job(job_id=str(uuid4()), idempotency_key=f"queue-{priority}-{uuid4()}", team="queue-order",
                gpus=1, estimated_minutes=10, priority=priority, status="queued", submitted_at=now))
        db.commit()
    response = client.get("/api/queue")
    assert response.status_code == 200
    priorities = [job["priority"] for job in response.json() if job["team"] == "queue-order"]
    assert priorities == ["high", "normal", "low"]
