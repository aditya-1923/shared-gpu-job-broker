from datetime import timedelta
from uuid import uuid4
from sqlalchemy import select
from sqlalchemy.orm import Session
from .models import Job, Node, Event

NODE_TYPES = {"gpu-s": (1, 1.00), "gpu-m": (4, 4.50), "gpu-l": (8, 8.50)}
PRIORITY_ORDER = {"high": 0, "normal": 1, "low": 2}

class CapacityUnavailable(Exception):
    pass

class FakeGPUProvider:
    """Deterministic fake provider. State is persisted in the Node table."""
    def launch_node(self, node_type: str, now, attempt: int = 0) -> Node:
        if node_type not in NODE_TYPES:
            raise ValueError("Unsupported node type")
        gpus, rate = NODE_TYPES[node_type]
        # Bursty capacity failure: every 17th launch attempt fails once.
        if attempt > 0 and attempt % 17 == 0:
            raise CapacityUnavailable("Simulated provider capacity burst")
        import random
        rng = random.Random(f"{node_type}:{now.isoformat()}:{attempt}")
        never_ready = rng.random() < 0.03
        delay = rng.randint(4, 8)
        return Node(node_id=str(uuid4()), node_type=node_type, total_gpus=gpus,
                    hourly_rate=rate, status="provisioning", launched_at=now,
                    provider_ready_at=None if never_ready else now + timedelta(minutes=delay),
                    provider_will_fail=never_ready)

class Scheduler:
    def __init__(self, idle_timeout_minutes: int = 10, policy: str = "fair"):
        self.idle_timeout_minutes = idle_timeout_minutes
        self.policy = policy
        self.provider = FakeGPUProvider()
        self.launch_attempts = 0
        self.team_last_served: dict[str, int] = {}

    def used_gpus(self, db: Session, node: Node) -> int:
        return sum(j.gpus for j in db.scalars(select(Job).where(Job.node_id == node.node_id, Job.status == "running")).all())

    def schedule(self, db: Session, now):
        queued = db.scalars(select(Job).where(Job.status == "queued")).all()
        if self.policy == "fair":
            queued.sort(key=lambda j: (PRIORITY_ORDER[j.priority], self.team_last_served.get(j.team, -1), j.submitted_at, j.id))
        else:
            queued.sort(key=lambda j: (PRIORITY_ORDER[j.priority], j.submitted_at, j.id))
        for job in queued:
            ready_nodes = db.scalars(select(Node).where(Node.status == "ready").order_by(Node.total_gpus)).all()
            candidate = next((n for n in ready_nodes if n.total_gpus - self.used_gpus(db, n) >= job.gpus), None)
            if candidate:
                job.node_id = candidate.node_id
                job.status = "running"
                job.started_at = now
                self.team_last_served[job.team] = job.id
                db.add(Event(occurred_at=now, entity_type="job", entity_id=job.job_id, event_type="started", details=f"node={candidate.node_id}"))
                continue
            # A provisioning node is already reserved capacity; do not launch a duplicate
            # for the same queued demand while it is warming up.
            pending = db.scalars(select(Node).where(Node.status == "provisioning")).all()
            if any(n.total_gpus >= job.gpus for n in pending):
                continue
            alive = db.query(Node).filter(Node.status.in_(["ready", "provisioning"])).count()
            if alive >= 10:
                continue
            node_type = "gpu-s" if job.gpus == 1 else ("gpu-m" if job.gpus <= 4 else "gpu-l")
            try:
                self.launch_attempts += 1
                node = self.provider.launch_node(node_type, now, self.launch_attempts)
                db.add(node)
                db.add(Event(occurred_at=now, entity_type="node", entity_id=node.node_id, event_type="launched", details=node_type))
            except CapacityUnavailable as exc:
                db.add(Event(occurred_at=now, entity_type="provider", entity_id="capacity", event_type="launch_failed", details=str(exc)))
                # Keep the job queued; the next clock tick retries.
                continue
        db.flush()

    def tick(self, db: Session, now):
        # Complete provider startup/failure transitions.
        nodes = db.scalars(select(Node).where(Node.status == "provisioning")).all()
        for node in nodes:
            if node.provider_will_fail and now >= node.launched_at + timedelta(minutes=15):
                node.status = "failed"
                node.terminated_at = now
                for job in db.scalars(select(Job).where(Job.node_id == node.node_id, Job.status == "running")).all():
                    job.status, job.node_id, job.started_at = "queued", None, None
                db.add(Event(occurred_at=now, entity_type="node", entity_id=node.node_id, event_type="startup_failed", details="Provider did not become ready"))
            elif node.provider_ready_at and now >= node.provider_ready_at:
                node.status = "ready"
                node.ready_at = now
                node.last_idle_at = now
                db.add(Event(occurred_at=now, entity_type="node", entity_id=node.node_id, event_type="ready", details=""))
        # Complete running jobs using estimated duration for interactive jobs.
        running = db.scalars(select(Job).where(Job.status == "running")).all()
        for job in running:
            if job.started_at and now >= job.started_at + timedelta(minutes=job.actual_minutes or job.estimated_minutes):
                job.status = job.outcome if job.outcome in ("failed", "cancelled") else "succeeded"
                job.finished_at = job.started_at + timedelta(minutes=job.actual_minutes or job.estimated_minutes)
                db.add(Event(occurred_at=job.finished_at, entity_type="job", entity_id=job.job_id, event_type=job.status, details=""))
        # Update idle timestamps and reap nodes.
        ready = db.scalars(select(Node).where(Node.status == "ready")).all()
        for node in ready:
            active = db.query(Job).filter(Job.node_id == node.node_id, Job.status == "running").count()
            if active:
                node.last_idle_at = None
            else:
                node.last_idle_at = node.last_idle_at or now
                if now - node.last_idle_at >= timedelta(minutes=self.idle_timeout_minutes):
                    node.status, node.terminated_at = "terminated", now
                    db.add(Event(occurred_at=now, entity_type="node", entity_id=node.node_id, event_type="terminated", details="idle_reaper"))
        self.schedule(db, now)
