# Shared GPU Job Broker

A full-stack take-home implementation for a fictional shared GPU compute broker. The repository contains a FastAPI service, SQLAlchemy persistence, PostgreSQL configuration, a deterministic fake GPU provider, a virtual clock, a React/TypeScript/Material UI dashboard, automated tests, and a CSV trace replay with policy comparison.

> **Simulation only:** no real cloud provider, GPU, or paid resource is used.

## 1. Quick start

### Docker Compose (recommended)

Requirements: Docker Desktop with Docker Compose.

```bash
docker compose up --build
```

- Dashboard: http://localhost:5173
- API documentation: http://localhost:8000/docs
- Health: http://localhost:8000/health

PostgreSQL data is persisted in the `postgres_data` volume. The Compose database credentials are local-development credentials only; replace them before using this setup outside a local machine.

### Local backend development

```bash
cd backend
python -m venv .venv
# Windows: .venv\\Scripts\\activate
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload
```

The default local database is SQLite (`backend/broker.db`). To use PostgreSQL, set `DATABASE_URL`, for example:

```bash
# PowerShell
$env:DATABASE_URL = "postgresql+psycopg://broker:broker_dev_only@localhost:5432/gpu_broker"

# macOS/Linux
export DATABASE_URL="postgresql+psycopg://broker:broker_dev_only@localhost:5432/gpu_broker"
```

### Local frontend development

```bash
cd frontend
npm install
npm run dev
```

The dashboard runs at http://localhost:5173. By default, the browser calls http://localhost:8000. Set `VITE_API_URL` before building if the API is hosted elsewhere.

## 2. Implemented requirements

| Assignment requirement | Implementation |
|---|---|
| Submit job + idempotency | Validated request, client key, unique database constraint, duplicate response |
| Scheduling | Best-fit ready node placement, same-team capacity sharing, demand-aware provisioning |
| Provider failures | Bursty capacity errors, bounded exponential retry, 3% deterministic startup failure model |
| Idle reaper | Configurable idle timeout; default 10 minutes |
| Job lifecycle | Queued, running, succeeded, failed, cancelled; queued/running cancellation |
| Fairness | Priority first, then durable team-aware round-robin ordering |
| Cost report | GPU-hours and team cost; idle/unallocated time attributed to platform overhead |
| Restart safety | Jobs, nodes, provider launch counter, simulated clock, events and execution segments persisted |
| Trace replay | Supplied CSV, per-team wait percentiles, costs, anomalies and fair-vs-FIFO comparison |
| Full-stack UI | Submit jobs, filter queue, cancel, inspect nodes/costs, advance clock, run trace comparison |

## 3. Architecture

```text
React + TypeScript + Material UI
          | REST / JSON
          v
       FastAPI
          |
          +---- Job API / validation / idempotency
          +---- Scheduler / team fairness / node placement
          +---- Fake GPU provider / retry / startup failures
          +---- Virtual clock / lifecycle / idle reaper
          +---- Cost attribution / trace replay
          |
          v
 SQLAlchemy 2.x
          |
          v
 PostgreSQL (Docker) or SQLite (local development)
```

### Main backend modules

- `backend/app/main.py`: API routes, request handling, persistence and cost report.
- `backend/app/models.py`: jobs, nodes, execution segments, provider state, clock and audit events.
- `backend/app/scheduler.py`: provider simulation, scheduling, retry, fairness, node lifecycle and reaper.
- `backend/app/replay.py`: isolated virtual-time trace simulator and policy comparison.
- `backend/app/schemas.py`: Pydantic request validation.
- `backend/tests/test_api.py`: API and core behavior tests.

## 4. Scheduling and policy decisions

1. **GPU sizes and node prices:** `gpu-s` = 1 GPU / $1.00 per hour; `gpu-m` = 4 GPUs / $4.50 per hour; `gpu-l` = 8 GPUs / $8.50 per hour.
2. **Node placement:** choose the smallest ready node that can satisfy the job's GPU request. If capacity is fragmented or insufficient, provision a node large enough for the current team's remaining queued demand, subject to the 10-live-node cap.
3. **Team isolation:** a node is assigned to one team and is never reassigned to another team during its lifetime. Jobs from the same team may share its free GPUs. This gives the security stakeholder's co-residency concern strong weight. The trade-off is less cross-team bin-packing and potentially higher idle cost.
4. **Fairness:** high, normal and low priority are strict ordering classes. Within each class, teams are ordered by their last successful service event. The ordering is updated after each placement, including provisioning reservations. The event history makes this tie-break restart-safe. Sustained high-priority traffic can delay lower priorities; priority aging is a possible future policy.
5. **No preemption:** normal nodes do not interrupt running jobs. High priority affects queue order only.
6. **Provider capacity errors:** launch failures use bounded exponential backoff (2, 4, 8, 16, then 30 minutes). Capacity failures occur in deterministic bursts at global provider attempts 41 and 42. The global attempt counter is persisted.
7. **Startup:** successful launches take 4–8 simulated minutes. A deterministic 3% sample never becomes ready and is failed after 15 minutes. The job remains queued and can retry.
8. **Idle reaping:** a ready node with no running jobs for the configured timeout is terminated. Default: 10 minutes (`IDLE_TIMEOUT_MINUTES`).
9. **Maximum capacity:** no more than 10 nodes may be in `ready` or `provisioning` state at once.
10. **Clock:** simulation time advances in one-minute increments. There are no real `sleep()` calls.

### Interruptible nodes (optional)

The simulator can use interruptible node prices at 35% of standard rates. Set `ENABLE_INTERRUPTIBLE=true` for the live scheduler, or select **Interruptible nodes** in the trace replay UI. Each node-hour has a deterministic 5% reclaim probability. A reclaim notice is issued two minutes before termination. Running jobs are re-queued and restart from the beginning; their previous execution segment remains in the cost ledger. This models lost work rather than pretending a checkpoint exists.

## 5. Cost attribution

- Node billing begins at launch and ends at termination, with a 10-minute minimum per node.
- A failed startup still incurs its billed node lifetime.
- **GPU-hours** are the requested GPU count multiplied by actual running time. Interrupted/retried segments are summed separately.
- The utilized share of a node's bill is allocated to teams in proportion to their GPU-seconds on that node.
- Idle and unallocated capacity, including startup and minimum-billing overhead, is assigned to `platform_idle_cost`.
- This avoids arbitrarily charging one team for shared platform inefficiency.
- The cost endpoint clips node billing and execution segments to the requested UTC time window.

## 6. API

| Method | Endpoint | Purpose |
|---|---|---|
| `GET` | `/health` | Health check |
| `POST` | `/api/jobs` | Submit job; accepts body `idempotency_key` or `Idempotency-Key` header |
| `GET` | `/api/jobs` | List jobs; supports `status`, `team`, `limit`, `offset` |
| `GET` | `/api/jobs/{job_id}` | Job detail and execution segments |
| `POST` | `/api/jobs/{job_id}/cancel` | Cancel queued or running job |
| `GET` | `/api/queue` | Queued jobs |
| `GET` | `/api/nodes` | Ready/provisioning nodes and GPU allocation |
| `GET` | `/api/costs?start=...&end=...` | GPU-hours and cost per team for a UTC window |
| `POST` | `/api/simulation/advance` | Advance virtual time by N minutes |
| `GET` | `/api/clock` | Current simulated time |
| `POST` | `/api/replay` | Replay trace and compare fair vs priority FIFO |
| `GET` | `/api/events` | Recent audit events |

Example job submission:

```bash
curl -X POST http://localhost:8000/api/jobs \\
  -H 'Content-Type: application/json' \\
  -H 'Idempotency-Key: vision-training-0001' \\
  -d '{"team":"vision","gpus":2,"estimated_minutes":45,"priority":"normal","idempotency_key":"vision-training-0001"}'
```

Valid GPU requests are 1, 2, 4 and 8. Duration must be between 1 and 10,080 minutes. Priority must be `low`, `normal` or `high`.

## 7. Trace replay and data-quality decisions

The replay uses the supplied `data/01a_trace.csv` without modifying it. It contains 494 submission rows:

- 492 valid rows are simulated.
- Two rows are rejected and reported: CSV row 88 requests 3 GPUs; CSV row 393 requests 16 GPUs. The assignment only permits 1, 2, 4 or 8 GPUs. The rows are not rounded or silently rewritten.
- The 492 valid rows include 443 succeeded, 31 failed and 18 cancelled outcomes.
- Failed and cancelled valid jobs still wait in the queue, run for `actual_minutes`, and contribute wait time, GPU-hours and cost.
- Wait time is first start minus submission. A job not started by the replay horizon is right-censored at the horizon and shown as queued at end.

The default replay compares team-aware fair scheduling with priority FIFO. With standard nodes and a 10-minute idle timeout, the current deterministic run is:

| Metric | Team-aware fair | Priority FIFO |
|---|---:|---:|
| Total node cost | $3,943.61 | $3,940.62 |
| Platform idle/unallocated cost | $1,708.49 | $1,705.50 |
| Nodes launched | 132 | 134 |
| Maximum concurrent live nodes | 10 | 10 |

Wait-time percentiles in minutes:

| Team | Fair p50 | Fair p90 | Fair p95 | FIFO p50 | FIFO p90 | FIFO p95 |
|---|---:|---:|---:|---:|---:|---:|
| forecast | 0.0 | 5.0 | 6.0 | 0.0 | 6.0 | 6.85 |
| nlp | 0.0 | 7.0 | 8.0 | 0.0 | 7.0 | 7.0 |
| platform | 0.0 | 7.2 | 18.2 | 0.0 | 29.6 | 62.8 |
| speech | 5.0 | 8.0 | 9.5 | 5.0 | 8.0 | 8.5 |
| vision | 8.0 | 65.0 | 67.0 | 8.0 | 65.0 | 66.0 |

**Interpretation:** the two policies have nearly identical total cost in this trace (about $3 difference). Team-aware fair materially improves the platform team's p95 wait (18.2 vs 62.8 minutes), while other teams' tails are similar. The policy is a fairness trade-off, not a claim that one policy dominates every metric.
### Optional interruptible comparison

Interruptible replay is an explicit scenario, not the default. In the current deterministic run, team-aware fair costs $1,740.50 and priority FIFO costs $1,854.52. The discount materially reduces node spend, but reclaimed jobs can repeat work, increasing GPU-hours and wait for some teams. The simulator deliberately restarts interrupted jobs from the beginning because it has no checkpoint implementation.

## 8. Run tests

```bash
cd backend
pytest -q
```

The current suite contains 16 passing tests. It covers health, idempotent submission, request validation, queued and running cancellation, execution-history retention, persisted clock/provider state, same-team sharing, cross-team isolation, provider capacity bursts, interruptible pricing/eviction replay, trace anomalies, priority queue ordering and the 10-node cap.

## 9. Known limitations / production hardening

- The project uses `Base.metadata.create_all()` plus a small forward-only compatibility migration for the added columns. A production service should use versioned Alembic migrations.
- The scheduler is designed for a single API process. A multi-worker deployment needs transactional row locking or a dedicated scheduler worker to prevent concurrent placement races.
- The fake provider is deterministic and intentionally simple; it is not an SDK adapter or a statistically calibrated cloud model.
- Team isolation is node-level. A production system would also need tenant-aware IAM, disk sanitization, network isolation, secrets management and audit controls.
- Interruptible work restarts from the beginning; checkpoint/restore is not implemented.
- Authentication, RBAC, quotas, rate limits, metrics/alerting and load tests are outside this take-home scope.
- Strict priority can starve low-priority jobs under sustained high-priority load; priority aging or weighted service classes would be a next iteration.

## 10. AI/tool disclosure and candidate time log

AI assistance (ChatGPT) was used to scaffold, review and improve code and documentation. The candidate must review and understand the implementation, run it locally, and disclose the actual time spent. Do not claim a time duration that was not measured.

- Started: [enter actual date/time]
- Finished: [enter actual date/time]
- Total hands-on time, including AI-tool use: [enter actual duration]
- Additional work beyond the suggested 3-hour time cap: [describe honestly]
