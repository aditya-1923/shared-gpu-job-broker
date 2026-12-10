from datetime import datetime, timedelta, timezone
from uuid import uuid4
from pathlib import Path
import os
from fastapi import FastAPI, Depends, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy.orm import Session
from sqlalchemy import select
from .database import Base, engine, get_db
from .models import Job, Node, ClockState, Event
from .schemas import JobCreate, AdvanceRequest, ReplayRequest
from .scheduler import Scheduler
from .replay import replay_trace

Base.metadata.create_all(bind=engine)
app = FastAPI(title="Shared GPU Job Broker", version="1.0.0", description="A simulated, persistent shared GPU job scheduling service.")
app.add_middleware(CORSMiddleware, allow_origins=["http://localhost:5173"], allow_credentials=True, allow_methods=["*"], allow_headers=["*"])
SCHEDULER = Scheduler(idle_timeout_minutes=int(os.getenv("IDLE_TIMEOUT_MINUTES", "10")))
TRACE_PATH = Path(os.getenv("TRACE_PATH", "../data/01a_trace.csv"))

def get_clock(db: Session):
    state = db.scalar(select(ClockState).limit(1))
    if not state:
        state = ClockState(current_time=datetime(2025, 3, 3, tzinfo=timezone.utc).replace(tzinfo=None))
        db.add(state); db.commit(); db.refresh(state)
    return state

def dump_job(j: Job):
    return {"job_id":j.job_id,"team":j.team,"gpus":j.gpus,"estimated_minutes":j.estimated_minutes,"priority":j.priority,"status":j.status,"node_id":j.node_id,"submitted_at":j.submitted_at.isoformat()+"Z","started_at":j.started_at.isoformat()+"Z" if j.started_at else None,"finished_at":j.finished_at.isoformat()+"Z" if j.finished_at else None,"failure_reason":j.failure_reason}

def dump_node(n: Node, db: Session):
    running = db.scalars(select(Job).where(Job.node_id==n.node_id, Job.status=="running")).all()
    used = sum(j.gpus for j in running)
    return {"node_id":n.node_id,"type":n.node_type,"gpus":n.total_gpus,"used_gpus":used,"free_gpus":n.total_gpus-used,"hourly_rate":n.hourly_rate,"status":n.status,"launched_at":n.launched_at.isoformat()+"Z","ready_at":n.ready_at.isoformat()+"Z" if n.ready_at else None}

@app.get("/health")
def health(): return {"status":"ok"}

@app.post("/api/jobs", status_code=201)
def submit_job(payload: JobCreate, db: Session=Depends(get_db)):
    existing = db.scalar(select(Job).where(Job.idempotency_key==payload.idempotency_key))
    if existing: return {**dump_job(existing), "duplicate":True}
    clock = get_clock(db)
    job = Job(job_id=str(uuid4()), idempotency_key=payload.idempotency_key, team=payload.team,
              gpus=payload.gpus, estimated_minutes=payload.estimated_minutes, priority=payload.priority,
              status="queued", submitted_at=clock.current_time)
    db.add(job); db.flush()
    db.add(Event(occurred_at=clock.current_time, entity_type="job", entity_id=job.job_id, event_type="submitted", details=payload.team))
    SCHEDULER.tick(db, clock.current_time)
    db.commit(); db.refresh(job)
    return {**dump_job(job), "duplicate":False}

@app.get("/api/jobs")
def list_jobs(status: str|None=None, team: str|None=None, db: Session=Depends(get_db)):
    q=select(Job)
    if status: q=q.where(Job.status==status)
    if team: q=q.where(Job.team==team)
    return [dump_job(j) for j in db.scalars(q.order_by(Job.submitted_at.desc())).all()]

@app.get("/api/jobs/{job_id}")
def get_job(job_id: str, db: Session=Depends(get_db)):
    j=db.scalar(select(Job).where(Job.job_id==job_id))
    if not j: raise HTTPException(404,"Job not found")
    return dump_job(j)

@app.post("/api/jobs/{job_id}/cancel")
def cancel_job(job_id: str, db: Session=Depends(get_db)):
    j=db.scalar(select(Job).where(Job.job_id==job_id))
    if not j: raise HTTPException(404,"Job not found")
    if j.status not in ("queued","running"): raise HTTPException(409,f"Cannot cancel a {j.status} job")
    clock=get_clock(db); j.status="cancelled"; j.finished_at=clock.current_time
    db.add(Event(occurred_at=clock.current_time,entity_type="job",entity_id=j.job_id,event_type="cancelled",details="user request"))
    db.commit(); return dump_job(j)

@app.get("/api/queue")
def queue(db: Session=Depends(get_db)):
    jobs=db.scalars(select(Job).where(Job.status=="queued").order_by(Job.priority,Job.submitted_at)).all()
    return [dump_job(j) for j in jobs]

@app.get("/api/nodes")
def nodes(db: Session=Depends(get_db)):
    return [dump_node(n,db) for n in db.scalars(select(Node).where(Node.status.in_(["ready","provisioning"])).order_by(Node.launched_at)).all()]

@app.post("/api/simulation/advance")
def advance_time(payload: AdvanceRequest, db: Session=Depends(get_db)):
    clock=get_clock(db); target=clock.current_time+timedelta(minutes=payload.minutes)
    # Minute stepping ensures startup, completion, and reaper events are not skipped.
    while clock.current_time < target:
        clock.current_time += timedelta(minutes=1)
        SCHEDULER.tick(db,clock.current_time)
    db.commit()
    return {"simulated_time":clock.current_time.isoformat()+"Z","jobs":db.query(Job).count(),"nodes_alive":db.query(Node).filter(Node.status.in_(["ready","provisioning"])).count()}

@app.get("/api/clock")
def clock(db: Session=Depends(get_db)):
    c=get_clock(db); return {"simulated_time":c.current_time.isoformat()+"Z"}

@app.get("/api/costs")
def costs(start: datetime | None = None, end: datetime | None = None, db: Session=Depends(get_db)):
    clock=get_clock(db); now=clock.current_time
    # Naive UTC is used consistently in persisted records; normalize ISO query values.
    start = start.replace(tzinfo=None) if start and start.tzinfo else start
    end = end.replace(tzinfo=None) if end and end.tzinfo else end
    window_start = start or min((n.launched_at for n in db.scalars(select(Node)).all()), default=now)
    window_end = end or now
    if window_end < window_start: raise HTTPException(422, "end must be greater than or equal to start")
    nodes=db.scalars(select(Node)).all(); by_team={}; team_gpu_seconds={}; platform=0.0; total=0.0
    for n in nodes:
        stop=n.terminated_at or now
        # Apply the 10-minute minimum to the node's lifetime, then clip billable seconds to the report window.
        billable_end=max(stop, n.launched_at+timedelta(minutes=10))
        bill_start=max(n.launched_at, window_start)
        bill_end=min(billable_end, window_end)
        billed=max(0,(bill_end-bill_start).total_seconds())
        if billed <= 0: continue
        node_cost=billed/3600*n.hourly_rate; total+=node_cost
        jobs=db.scalars(select(Job).where(Job.node_id==n.node_id)).all()
        usage={}
        for j in jobs:
            if not j.started_at: continue
            job_start=max(j.started_at, window_start)
            job_end=min(j.finished_at or now, window_end)
            seconds=max(0,(job_end-job_start).total_seconds())*j.gpus
            if seconds:
                usage[j.team]=usage.get(j.team,0)+seconds
                team_gpu_seconds[j.team]=team_gpu_seconds.get(j.team,0)+seconds
        used=sum(usage.values())
        if used:
            alloc=node_cost*min(1.0,used/(n.total_gpus*billed))
            for team,amount in usage.items(): by_team[team]=by_team.get(team,0)+alloc*amount/used
            platform += node_cost-alloc
        else: platform+=node_cost
    return {"window":{"from":window_start.isoformat()+"Z","to":window_end.isoformat()+"Z"},"total_cost":round(total,4),"platform_idle_cost":round(platform,4),"teams":[{"team":t,"gpu_hours":round(team_gpu_seconds[t]/3600,4),"allocated_cost":round(c,4)} for t,c in sorted(by_team.items())]}

@app.post("/api/replay")
def run_replay(payload: ReplayRequest, db: Session=Depends(get_db)):
    path=Path(os.getenv("TRACE_PATH", str(Path(__file__).resolve().parents[2]/"data"/"01a_trace.csv")))
    if not path.exists(): raise HTTPException(404,f"Trace file not found: {path}")
    primary=replay_trace(str(path),payload.policy,payload.idle_timeout_minutes)
    alternate_policy="priority_fifo" if payload.policy=="fair" else "fair"
    alternate=replay_trace(str(path),alternate_policy,payload.idle_timeout_minutes)
    return {"selected":primary,"comparison":alternate,"comparison_policy":alternate_policy}

@app.get("/api/events")
def events(limit: int=100, db: Session=Depends(get_db)):
    return [{"at":e.occurred_at.isoformat()+"Z","entity":e.entity_type,"id":e.entity_id,"event":e.event_type,"details":e.details} for e in db.scalars(select(Event).order_by(Event.id.desc()).limit(min(limit,500))).all()]
