"""Persistent, deterministic scheduler for the simulated GPU provider."""
from datetime import timedelta
from uuid import uuid4
import random
from sqlalchemy import select, func
from sqlalchemy.orm import Session
from .models import Job, Node, Event, JobRun, ProviderState

NODE_TYPES = {"gpu-s": (1, 1.00), "gpu-m": (4, 4.50), "gpu-l": (8, 8.50)}
PRIORITY_ORDER = {"high": 0, "normal": 1, "low": 2}


class CapacityUnavailable(Exception):
    """Provider has temporarily exhausted capacity."""


class FakeGPUProvider:
    """Provider simulator. All resulting machine state is persisted as Node rows."""
    def launch_node(self, node_type: str, now, attempt: int = 1, interruptible: bool = False, tenant_team: str | None = None) -> Node:
        if node_type not in NODE_TYPES:
            raise ValueError(f"Unsupported node type: {node_type}")
        gpus, standard_rate = NODE_TYPES[node_type]
        # Deterministic capacity burst: attempts 41 and 42 fail, then capacity recovers.
        if attempt > 1 and attempt % 41 in (0, 1):
            raise CapacityUnavailable("Simulated temporary provider capacity exhaustion")
        rng = random.Random(f"{node_type}:{now.isoformat()}:{attempt}:{interruptible}")
        never_ready = rng.random() < 0.03
        startup_minutes = rng.randint(4, 8)
        rate = standard_rate * (0.35 if interruptible else 1.0)
        return Node(
            node_id=str(uuid4()), node_type=node_type, tenant_team=tenant_team, total_gpus=gpus,
            hourly_rate=rate, status="provisioning", launched_at=now,
            provider_ready_at=None if never_ready else now + timedelta(minutes=startup_minutes),
            provider_will_fail=never_ready, interruptible=interruptible,
        )


class Scheduler:
    def __init__(self, idle_timeout_minutes: int = 10, policy: str = "fair", include_interruptible: bool = False):
        self.idle_timeout_minutes = idle_timeout_minutes
        self.policy = policy
        self.include_interruptible = include_interruptible
        self.provider = FakeGPUProvider()

    @staticmethod
    def used_gpus(db: Session, node: Node) -> int:
        return int(db.scalar(select(func.coalesce(func.sum(Job.gpus), 0)).where(
            Job.node_id == node.node_id, Job.status == "running")) or 0)

    @staticmethod
    def _last_team_service(db: Session) -> dict[str, int]:
        # Event IDs are durable and provide a restart-safe last-served sequence.
        rows = db.execute(select(Job.team, func.max(Event.id))
            .join(Event, (Event.entity_id == Job.job_id) & (Event.event_type == "started"))
            .group_by(Job.team)).all()
        return {team: int(last_id or 0) for team, last_id in rows}

    def _launch(self, db: Session, job: Job, now, node_type: str | None = None) -> None:
        provider_state = db.get(ProviderState, 1)
        if provider_state is None:
            provider_state = ProviderState(id=1, launch_attempts=0)
            db.add(provider_state)
            db.flush()
        provider_state.launch_attempts += 1
        job.launch_attempts += 1
        try:
            node_type = node_type or ("gpu-s" if job.gpus == 1 else ("gpu-m" if job.gpus <= 4 else "gpu-l"))
            node = self.provider.launch_node(node_type, now, provider_state.launch_attempts, self.include_interruptible, job.team)
            db.add(node)
            db.add(Event(occurred_at=now, entity_type="node", entity_id=node.node_id,
                         event_type="launched", details=f"{node_type}; interruptible={node.interruptible}"))
            db.flush()  # Make the new reservation visible to the next queued job in this pass.
            job.next_attempt_at = now + timedelta(minutes=9)
        except CapacityUnavailable as exc:
            delay = min(30, 2 ** min(job.launch_attempts, 5))
            job.next_attempt_at = now + timedelta(minutes=delay)
            db.add(Event(occurred_at=now, entity_type="job", entity_id=job.job_id,
                         event_type="launch_failed", details=f"attempt={job.launch_attempts}; retry_in={delay}m; {exc}"))

    def schedule(self, db: Session, now) -> None:
        queued = db.scalars(select(Job).where(Job.status == "queued")).all()
        last_served = self._last_team_service(db) if self.policy == "fair" else {}
        # Re-select after each placement so a team that just received service moves
        # behind other waiting teams in the same scheduling pass.
        pending = list(queued)
        while pending:
            if self.policy == "fair":
                pending.sort(key=lambda j: (PRIORITY_ORDER[j.priority], last_served.get(j.team, 0), j.submitted_at, j.id))
            else:
                pending.sort(key=lambda j: (PRIORITY_ORDER[j.priority], j.submitted_at, j.id))
            job = pending.pop(0)
            ready_nodes = db.scalars(select(Node).where(Node.status == "ready", Node.eviction_at.is_(None)).order_by(Node.total_gpus)).all()
            candidate = next((n for n in ready_nodes if (n.tenant_team is None or n.tenant_team == job.team)
                              and n.total_gpus - self.used_gpus(db, n) >= job.gpus), None)
            if candidate:
                job.node_id, job.status, job.started_at = candidate.node_id, "running", now
                if candidate.tenant_team is None:
                    candidate.tenant_team = job.team
                job.next_attempt_at = None
                candidate.last_idle_at = None
                db.add(JobRun(job_id=job.job_id, node_id=candidate.node_id, team=job.team,
                              gpus=job.gpus, started_at=now))
                db.add(Event(occurred_at=now, entity_type="job", entity_id=job.job_id,
                             event_type="started", details=f"node={candidate.node_id}; team={job.team}"))
                db.flush()
                last_served[job.team] = max(last_served.values(), default=0) + 1
                continue

            # Backoff applies only to another provider launch, not to placement on
            # capacity that has become ready in the meantime.
            if job.next_attempt_at and now < job.next_attempt_at:
                continue
            alive_nodes = db.scalars(select(Node).where(Node.status.in_(["ready", "provisioning"]))).all()
            if len(alive_nodes) >= 10:
                continue
            team_nodes = [n for n in alive_nodes if n.tenant_team in (None, job.team)
                          and (n.status != "ready" or n.eviction_at is None)]
            team_demand = int(db.scalar(select(func.coalesce(func.sum(Job.gpus), 0)).where(
                Job.status == "queued", Job.team == job.team)) or 0)
            team_capacity = sum((n.total_gpus - self.used_gpus(db, n)) if n.status == "ready" else n.total_gpus
                                for n in team_nodes)
            remaining_demand = max(0, team_demand - team_capacity)
            compatible_warm = any(n.status == "provisioning" and n.total_gpus >= job.gpus
                                  and (n.tenant_team is None or n.tenant_team == job.team) for n in team_nodes)
            if compatible_warm and remaining_demand <= 0:
                continue
            # Fragmented free capacity across several nodes cannot satisfy one job;
            # launch a fitting node even if aggregate free GPU count looks sufficient.
            if remaining_demand <= 0:
                remaining_demand = job.gpus
            # Scale the next node to the remaining same-team demand. This allows
            # same-team workloads to share larger nodes without cross-team co-residency.
            target_gpus = max(job.gpus, remaining_demand)
            if target_gpus >= 6:
                node_type = "gpu-l"
            elif target_gpus >= 2:
                node_type = "gpu-m"
            else:
                node_type = "gpu-s"
            self._launch(db, job, now, node_type=node_type)
            last_served[job.team] = max(last_served.values(), default=0) + 1
        db.flush()

    def tick(self, db: Session, now) -> None:
        # Complete provisioning and permanent startup failures.
        provisioning = db.scalars(select(Node).where(Node.status == "provisioning")).all()
        for node in provisioning:
            if node.provider_will_fail and now >= node.launched_at + timedelta(minutes=15):
                node.status, node.terminated_at = "failed", now
                db.add(Event(occurred_at=now, entity_type="node", entity_id=node.node_id,
                             event_type="startup_failed", details="Provider readiness timeout after 15 minutes"))
            elif node.provider_ready_at and now >= node.provider_ready_at:
                node.status, node.ready_at, node.last_idle_at = "ready", now, now
                db.add(Event(occurred_at=now, entity_type="node", entity_id=node.node_id, event_type="ready", details=""))

        # Interruptible capacity gives two minutes' notice; affected jobs are safely re-queued.
        if self.include_interruptible:
            interruptible_nodes = db.scalars(select(Node).where(Node.status == "ready", Node.interruptible,
                Node.eviction_at.is_(None))).all()
            for node in interruptible_nodes:
                # Sample once at each elapsed node-hour boundary: 5% probability per node-hour.
                elapsed_seconds = max(0, int((now - node.launched_at).total_seconds()))
                elapsed_hours = elapsed_seconds // 3600
                at_hour_boundary = elapsed_hours > 0 and elapsed_seconds % 3600 < 60
                rng = random.Random(f"eviction:{node.node_id}:{elapsed_hours}")
                if at_hour_boundary and rng.random() < 0.05:
                    node.eviction_at = now + timedelta(minutes=2)
                    db.add(Event(occurred_at=now, entity_type="node", entity_id=node.node_id,
                                 event_type="eviction_notice", details="Provider reclaim notice; 2 minutes"))

        running = db.scalars(select(Job).where(Job.status == "running")).all()
        for job in running:
            duration = job.actual_minutes if job.actual_minutes is not None else job.estimated_minutes
            if job.started_at and now >= job.started_at + timedelta(minutes=duration):
                job.status = job.outcome if job.outcome in ("failed", "cancelled") else "succeeded"
                job.finished_at = job.started_at + timedelta(minutes=duration)
                run = db.scalar(select(JobRun).where(JobRun.job_id == job.job_id, JobRun.finished_at.is_(None)).order_by(JobRun.id.desc()))
                if run:
                    run.finished_at, run.outcome = job.finished_at, job.status
                db.add(Event(occurred_at=job.finished_at, entity_type="job", entity_id=job.job_id,
                             event_type=job.status, details=""))

        for node in db.scalars(select(Node).where(Node.status == "ready", Node.eviction_at.is_not(None))).all():
            if node.eviction_at and now >= node.eviction_at:
                affected = db.scalars(select(Job).where(Job.node_id == node.node_id, Job.status == "running")).all()
                for job in affected:
                    run = db.scalar(select(JobRun).where(JobRun.job_id == job.job_id, JobRun.finished_at.is_(None)).order_by(JobRun.id.desc()))
                    if run:
                        run.finished_at, run.outcome = now, "interrupted"
                    job.status, job.node_id, job.started_at = "queued", None, None
                    job.next_attempt_at = now
                    db.add(Event(occurred_at=now, entity_type="job", entity_id=job.job_id,
                                 event_type="requeued_after_eviction", details="Job restarted from beginning"))
                node.status, node.terminated_at = "terminated", now
                db.add(Event(occurred_at=now, entity_type="node", entity_id=node.node_id,
                             event_type="evicted", details="Interruptible node reclaimed"))


        for node in db.scalars(select(Node).where(Node.status == "ready")).all():
            active = db.scalar(select(func.count()).select_from(Job).where(
                Job.node_id == node.node_id, Job.status == "running")) or 0
            if active:
                node.last_idle_at = None
            else:
                node.last_idle_at = node.last_idle_at or now
                if now - node.last_idle_at >= timedelta(minutes=self.idle_timeout_minutes):
                    node.status, node.terminated_at = "terminated", now
                    db.add(Event(occurred_at=now, entity_type="node", entity_id=node.node_id,
                                 event_type="terminated", details="idle_reaper"))
        self.schedule(db, now)
