from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4
import os

from fastapi import FastAPI, Depends, HTTPException, Header, Query
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import select, func, text, inspect, case
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from .database import Base, engine, get_db
from .models import Job, Node, ClockState, Event, JobRun
from .schemas import JobCreate, AdvanceRequest, ReplayRequest
from .scheduler import Scheduler
from .replay import replay_trace


def _initialize_schema():
    Base.metadata.create_all(bind=engine)
    # Small forward-only compatibility migration for earlier take-home bundles.
    additions = {
        "jobs": {
            "launch_attempts": "INTEGER NOT NULL DEFAULT 0",
            "next_attempt_at": "DATETIME NULL",
        },
        "nodes": {
            "interruptible": "BOOLEAN NOT NULL DEFAULT FALSE",
            "eviction_at": "DATETIME NULL",
            "tenant_team": "VARCHAR(100) NULL",
        },
    }
    inspector = inspect(engine)
    with engine.begin() as connection:
        for table, columns in additions.items():
            existing = {column["name"] for column in inspector.get_columns(table)}
            for name, definition in columns.items():
                if name not in existing:
                    connection.execute(text(f"ALTER TABLE {table} ADD COLUMN {name} {definition}"))


_initialize_schema()

@asynccontextmanager
async def lifespan(app: FastAPI):
    yield


app = FastAPI(title="Shared GPU Job Broker", version="2.0.0",
    description="Persistent full-stack GPU scheduling simulator with virtual time and cost attribution.", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=os.getenv("CORS_ORIGINS", "http://localhost:5173").split(","),
    allow_credentials=True, allow_methods=["*"], allow_headers=["*"])
SCHEDULER = Scheduler(idle_timeout_minutes=int(os.getenv("IDLE_TIMEOUT_MINUTES", "10")),
    include_interruptible=os.getenv("ENABLE_INTERRUPTIBLE", "false").lower() == "true")


def get_clock(db: Session):
    state = db.scalar(select(ClockState).order_by(ClockState.id).limit(1))
    if not state:
        state = ClockState(current_time=datetime(2025, 3, 3, tzinfo=timezone.utc).replace(tzinfo=None))
        db.add(state)
        db.commit()
        db.refresh(state)
    return state


def iso(value):
    return value.isoformat() + "Z" if value else None


def dump_job(job: Job):
    return {"job_id": job.job_id, "team": job.team, "gpus": job.gpus,
        "estimated_minutes": job.estimated_minutes, "priority": job.priority, "status": job.status,
        "node_id": job.node_id, "submitted_at": iso(job.submitted_at), "started_at": iso(job.started_at),
        "finished_at": iso(job.finished_at), "failure_reason": job.failure_reason,
        "launch_attempts": job.launch_attempts}


def dump_node(node: Node, db: Session):
    used = int(db.scalar(select(func.coalesce(func.sum(Job.gpus), 0)).where(
        Job.node_id == node.node_id, Job.status == "running")) or 0)
    return {"node_id": node.node_id, "type": node.node_type, "gpus": node.total_gpus,
        "used_gpus": used, "free_gpus": node.total_gpus - used, "hourly_rate": node.hourly_rate,
        "status": node.status, "tenant_team": node.tenant_team, "interruptible": node.interruptible,
        "launched_at": iso(node.launched_at), "ready_at": iso(node.ready_at), "eviction_at": iso(node.eviction_at)}


@app.get("/health")
def health(db: Session = Depends(get_db)):
    try:
        db.execute(text("SELECT 1"))
    except Exception as exc:
        raise HTTPException(503, "Database is unavailable") from exc
    return {"status": "ok", "database": "connected"}


@app.post("/api/jobs", status_code=201)
def submit_job(payload: JobCreate, db: Session = Depends(get_db), idempotency_header: str | None = Header(default=None, alias="Idempotency-Key")):
    key = idempotency_header or payload.idempotency_key
    if len(key) > 200 or not key.strip():
        raise HTTPException(422, "Idempotency-Key must contain 1-200 non-whitespace characters")
    existing = db.scalar(select(Job).where(Job.idempotency_key == key))
    if existing:
        return {**dump_job(existing), "duplicate": True}
    clock = get_clock(db)
    job = Job(job_id=str(uuid4()), idempotency_key=key, team=payload.team, gpus=payload.gpus,
        estimated_minutes=payload.estimated_minutes, priority=payload.priority,
        status="queued", submitted_at=clock.current_time)
    db.add(job)
    try:
        db.flush()
        db.add(Event(occurred_at=clock.current_time, entity_type="job", entity_id=job.job_id,
                     event_type="submitted", details=f"team={payload.team}; gpus={payload.gpus}"))
        SCHEDULER.tick(db, clock.current_time)
        db.commit()
        db.refresh(job)
        return {**dump_job(job), "duplicate": False}
    except IntegrityError:
        db.rollback()
        existing = db.scalar(select(Job).where(Job.idempotency_key == key))
        if existing:
            return {**dump_job(existing), "duplicate": True}
        raise HTTPException(409, "Unable to create job due to a concurrent update")


@app.get("/api/jobs")
def list_jobs(status: str | None = None, team: str | None = None,
              limit: int = Query(default=100, ge=1, le=500), offset: int = Query(default=0, ge=0),
              db: Session = Depends(get_db)):
    query = select(Job)
    if status:
        if status not in {"queued", "running", "succeeded", "failed", "cancelled"}:
            raise HTTPException(422, "Unsupported job status")
        query = query.where(Job.status == status)
    if team:
        query = query.where(Job.team == team)
    return [dump_job(j) for j in db.scalars(query.order_by(Job.submitted_at.desc(), Job.id.desc()).limit(limit).offset(offset)).all()]


@app.get("/api/jobs/{job_id}")
def get_job(job_id: str, db: Session = Depends(get_db)):
    job = db.scalar(select(Job).where(Job.job_id == job_id))
    if not job:
        raise HTTPException(404, "Job not found")
    result = dump_job(job)
    result["runs"] = [{"node_id": r.node_id, "gpus": r.gpus, "started_at": iso(r.started_at),
        "finished_at": iso(r.finished_at), "outcome": r.outcome}
        for r in db.scalars(select(JobRun).where(JobRun.job_id == job_id).order_by(JobRun.id)).all()]
    return result


@app.post("/api/jobs/{job_id}/cancel")
def cancel_job(job_id: str, db: Session = Depends(get_db)):
    job = db.scalar(select(Job).where(Job.job_id == job_id))
    if not job:
        raise HTTPException(404, "Job not found")
    if job.status not in ("queued", "running"):
        raise HTTPException(409, f"Cannot cancel a {job.status} job")
    clock = get_clock(db)
    if job.status == "running":
        run = db.scalar(select(JobRun).where(JobRun.job_id == job.job_id, JobRun.finished_at.is_(None)).order_by(JobRun.id.desc()))
        if run:
            run.finished_at, run.outcome = clock.current_time, "cancelled"
    job.status, job.finished_at = "cancelled", clock.current_time
    db.add(Event(occurred_at=clock.current_time, entity_type="job", entity_id=job.job_id,
                 event_type="cancelled", details="user request"))
    SCHEDULER.tick(db, clock.current_time)
    db.commit()
    return dump_job(job)


@app.get("/api/queue")
def queue(db: Session = Depends(get_db)):
    priority_rank = case((Job.priority == "high", 0), (Job.priority == "normal", 1), else_=2)
    jobs = db.scalars(select(Job).where(Job.status == "queued").order_by(priority_rank, Job.submitted_at, Job.id)).all()
    return [dump_job(j) for j in jobs]


@app.get("/api/nodes")
def nodes(db: Session = Depends(get_db)):
    rows = db.scalars(select(Node).where(Node.status.in_(["ready", "provisioning"])).order_by(Node.launched_at)).all()
    return [dump_node(n, db) for n in rows]


@app.post("/api/simulation/advance")
def advance_time(payload: AdvanceRequest, db: Session = Depends(get_db)):
    clock = get_clock(db)
    target = clock.current_time + timedelta(minutes=payload.minutes)
    while clock.current_time < target:
        clock.current_time += timedelta(minutes=1)
        SCHEDULER.tick(db, clock.current_time)
    db.commit()
    return {"simulated_time": iso(clock.current_time),
        "jobs": int(db.scalar(select(func.count()).select_from(Job)) or 0),
        "nodes_alive": int(db.scalar(select(func.count()).select_from(Node).where(Node.status.in_(["ready", "provisioning"]))) or 0)}


@app.get("/api/clock")
def clock(db: Session = Depends(get_db)):
    return {"simulated_time": iso(get_clock(db).current_time)}


@app.get("/api/costs")
def costs(start: datetime | None = None, end: datetime | None = None, db: Session = Depends(get_db)):
    now = get_clock(db).current_time
    start = start.replace(tzinfo=None) if start and start.tzinfo else start
    end = end.replace(tzinfo=None) if end and end.tzinfo else end
    all_nodes = db.scalars(select(Node)).all()
    window_start = start or min((n.launched_at for n in all_nodes), default=now)
    window_end = end or now
    if window_end < window_start:
        raise HTTPException(422, "end must be greater than or equal to start")

    team_cost, team_gpu_seconds = {}, {}
    total_cost = platform_idle_cost = 0.0
    for node in all_nodes:
        node_end = node.terminated_at or now
        # A node incurs a 10-minute minimum lifetime charge, including failed startup attempts.
        bill_end = max(node_end, node.launched_at + timedelta(minutes=10))
        bill_start_clip = max(node.launched_at, window_start)
        bill_end_clip = min(bill_end, window_end)
        billed_seconds = max(0.0, (bill_end_clip - bill_start_clip).total_seconds())
        if billed_seconds <= 0:
            continue
        node_cost = billed_seconds / 3600 * node.hourly_rate
        total_cost += node_cost
        usage_by_team = {}
        runs = db.scalars(select(JobRun).where(JobRun.node_id == node.node_id)).all()
        for run in runs:
            run_start = max(run.started_at, window_start)
            run_end = min(run.finished_at or now, window_end)
            seconds = max(0.0, (run_end - run_start).total_seconds()) * run.gpus
            if seconds:
                usage_by_team[run.team] = usage_by_team.get(run.team, 0.0) + seconds
                team_gpu_seconds[run.team] = team_gpu_seconds.get(run.team, 0.0) + seconds
        used_gpu_seconds = sum(usage_by_team.values())
        allocatable = node_cost * min(1.0, used_gpu_seconds / max(1.0, node.total_gpus * billed_seconds))
        if used_gpu_seconds:
            for team, seconds in usage_by_team.items():
                team_cost[team] = team_cost.get(team, 0.0) + allocatable * seconds / used_gpu_seconds
        platform_idle_cost += node_cost - allocatable

    return {"window": {"from": iso(window_start), "to": iso(window_end)},
        "total_cost": round(total_cost, 4), "platform_idle_cost": round(platform_idle_cost, 4),
        "teams": [{"team": team, "gpu_hours": round(team_gpu_seconds[team] / 3600, 4),
            "allocated_cost": round(team_cost.get(team, 0.0), 4)} for team in sorted(team_cost)]}


@app.post("/api/replay")
def run_replay(payload: ReplayRequest):
    path = Path(os.getenv("TRACE_PATH", str(Path(__file__).resolve().parents[2] / "data" / "01a_trace.csv")))
    if not path.exists():
        raise HTTPException(404, f"Trace file not found: {path}")
    primary = replay_trace(str(path), payload.policy, payload.idle_timeout_minutes, payload.include_interruptible)
    alternate_policy = "priority_fifo" if payload.policy == "fair" else "fair"
    alternate = replay_trace(str(path), alternate_policy, payload.idle_timeout_minutes, payload.include_interruptible)
    return {"selected": primary, "comparison": alternate, "comparison_policy": alternate_policy}


@app.get("/api/events")
def events(limit: int = Query(default=100, ge=1, le=500), db: Session = Depends(get_db)):
    return [{"at": iso(e.occurred_at), "entity": e.entity_type, "id": e.entity_id,
        "event": e.event_type, "details": e.details}
        for e in db.scalars(select(Event).order_by(Event.id.desc()).limit(limit)).all()]
