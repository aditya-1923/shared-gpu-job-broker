from datetime import datetime, timezone
from sqlalchemy import String, Integer, Float, DateTime, ForeignKey, Text, Index, Boolean
from sqlalchemy.orm import Mapped, mapped_column
from .database import Base


def utcnow():
    return datetime.now(timezone.utc).replace(tzinfo=None)


class Job(Base):
    __tablename__ = "jobs"
    id: Mapped[int] = mapped_column(primary_key=True)
    job_id: Mapped[str] = mapped_column(String(36), unique=True, index=True)
    idempotency_key: Mapped[str] = mapped_column(String(200), unique=True, index=True)
    team: Mapped[str] = mapped_column(String(100), index=True)
    gpus: Mapped[int] = mapped_column(Integer)
    estimated_minutes: Mapped[int] = mapped_column(Integer)
    priority: Mapped[str] = mapped_column(String(10), default="normal", index=True)
    status: Mapped[str] = mapped_column(String(20), default="queued", index=True)
    submitted_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)
    started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    node_id: Mapped[str | None] = mapped_column(String(36), ForeignKey("nodes.node_id"), nullable=True)
    actual_minutes: Mapped[int | None] = mapped_column(Integer, nullable=True)
    outcome: Mapped[str | None] = mapped_column(String(20), nullable=True)
    failure_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    launch_attempts: Mapped[int] = mapped_column(Integer, default=0)
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class Node(Base):
    __tablename__ = "nodes"
    id: Mapped[int] = mapped_column(primary_key=True)
    node_id: Mapped[str] = mapped_column(String(36), unique=True, index=True)
    node_type: Mapped[str] = mapped_column(String(20))
    tenant_team: Mapped[str | None] = mapped_column(String(100), nullable=True, index=True)
    total_gpus: Mapped[int] = mapped_column(Integer)
    hourly_rate: Mapped[float] = mapped_column(Float)
    status: Mapped[str] = mapped_column(String(20), index=True)
    launched_at: Mapped[datetime] = mapped_column(DateTime)
    ready_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    terminated_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_idle_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    provider_ready_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    provider_will_fail: Mapped[bool] = mapped_column(Boolean, default=False)
    interruptible: Mapped[bool] = mapped_column(Boolean, default=False)
    eviction_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class ClockState(Base):
    __tablename__ = "clock_state"
    id: Mapped[int] = mapped_column(primary_key=True)
    current_time: Mapped[datetime] = mapped_column(DateTime)


class Event(Base):
    __tablename__ = "events"
    id: Mapped[int] = mapped_column(primary_key=True)
    occurred_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, index=True)
    entity_type: Mapped[str] = mapped_column(String(30))
    entity_id: Mapped[str] = mapped_column(String(100))
    event_type: Mapped[str] = mapped_column(String(50))
    details: Mapped[str] = mapped_column(Text, default="")


Index("ix_jobs_team_status", Job.team, Job.status)
Index("ix_nodes_status_type", Node.status, Node.node_type)


class JobRun(Base):
    """Immutable execution segment; preserves accounting across eviction/requeue."""
    __tablename__ = "job_runs"
    id: Mapped[int] = mapped_column(primary_key=True)
    job_id: Mapped[str] = mapped_column(String(36), ForeignKey("jobs.job_id"), index=True)
    node_id: Mapped[str] = mapped_column(String(36), ForeignKey("nodes.node_id"), index=True)
    team: Mapped[str] = mapped_column(String(100), index=True)
    gpus: Mapped[int] = mapped_column(Integer)
    started_at: Mapped[datetime] = mapped_column(DateTime)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    outcome: Mapped[str | None] = mapped_column(String(30), nullable=True)


class ProviderState(Base):
    __tablename__ = "provider_state"
    id: Mapped[int] = mapped_column(primary_key=True)
    launch_attempts: Mapped[int] = mapped_column(Integer, default=0)
