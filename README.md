# Shared GPU Job Broker

A full-stack take-home implementation for a fictional shared GPU compute broker. It contains a FastAPI API, SQLAlchemy persistence, PostgreSQL, a fake cloud provider, a virtual clock, a React/TypeScript/Material UI dashboard, tests, and a deterministic CSV trace replay.

## Quick start (Docker)

Requirements: Docker Desktop with Compose.

```bash
docker compose up --build
```

- UI: http://localhost:5173
- API docs: http://localhost:8000/docs
- Health: http://localhost:8000/health

The first startup may take a minute while images are built. PostgreSQL data is persisted in the `postgres_data` volume.

## Local backend development

```bash
cd backend
python -m venv .venv
# Windows: .venv\\Scripts\\activate
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload
```

By default the API uses a local SQLite file (`backend/broker.db`) so it can run without Docker. To use PostgreSQL, set `DATABASE_URL` to a PostgreSQL SQLAlchemy URL before starting the API.

## Local frontend development

```bash
cd frontend
npm install
npm run dev
```

Vite serves the dashboard at http://localhost:5173. The API defaults to http://localhost:8000; set `VITE_API_URL` if needed.

## Main API

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/api/jobs` | Submit job; requires an idempotency key |
| GET | `/api/jobs` | List jobs; optional `status` and `team` filters |
| GET | `/api/jobs/{job_id}` | Get one job |
| POST | `/api/jobs/{job_id}/cancel` | Cancel queued or running job |
| GET | `/api/queue` | View queued jobs |
| GET | `/api/nodes` | View ready/provisioning nodes and GPU availability |
| GET | `/api/costs?start=...&end=...` | Cost and GPU-hour report for an optional UTC time window |
| POST | `/api/simulation/advance` | Advance virtual clock by N minutes |
| GET | `/api/clock` | Current virtual time |
| POST | `/api/replay` | Replay supplied trace and compare two policies |
| GET | `/api/events` | Recent audit events |

Example submission:

```bash
curl -X POST http://localhost:8000/api/jobs \\
  -H 'Content-Type: application/json' \\
  -d '{"team":"vision","gpus":2,"estimated_minutes":45,"priority":"normal","idempotency_key":"vision-run-0001"}'
```

## Scheduling policy and assumptions

1. Valid GPU requests are 1, 2, 4, or 8. Requests are placed on the smallest ready node with enough free GPUs (best fit).
2. Priority order is high, normal, low. The fair policy uses team-aware last-served ordering within each priority. It is a lightweight approximation of round-robin fairness, not a strict weighted-fair-queueing implementation.
3. Running jobs are never preempted. High priority affects queued-job ordering only.
4. Node types: gpu-s = 1 GPU at $1.00/hour; gpu-m = 4 GPUs at $4.50/hour; gpu-l = 8 GPUs at $8.50/hour. Maximum 10 live nodes.
5. Startup takes 4–8 simulated minutes. The fake provider models approximately 3% startup failures and a deterministic capacity-failure hook. Failed jobs/nodes are recorded as events; queued work remains eligible for retry.
6. Nodes are billed from launch, with a 10-minute minimum. The idle reaper uses a configurable 10-minute default.
7. The cost report allocates the utilized share of node cost to teams in proportion to requested GPU-seconds. Idle/unallocated capacity is assigned to `platform_idle_cost`. This avoids charging a single team for shared platform inefficiency.
8. Jobs submitted through the API complete after their estimated duration. Trace replay uses `actual_minutes` and the supplied outcome.
9. The service clock and all job/node/event records are persisted. The fake provider's state is represented by the persisted node records, so a process restart does not erase launched nodes or their billing interval. Scheduler fairness's in-memory tie-break state is intentionally best-effort and can be reconstructed from event history in a production hardening pass.
10. Interruptible nodes are not enabled in the baseline. This avoids adding eviction/retry complexity before core scheduling, accounting, and restart safety are correct.

## Trace replay

The supplied `data/01a_trace.csv` is replayed with a virtual minute-step clock. The replay reports per-team p50/p90/p95 wait time, allocated cost, total node cost, platform idle/unallocated cost, and rejected malformed rows. The comparison runs `fair` against `priority_fifo` (or vice versa).

Data quality decision: the CSV contains two unsupported GPU requests (3 and 16). The exercise defines valid requests as 1, 2, 4, or 8. Those rows are surfaced in `anomalies` and excluded from the valid-job simulation; they are not silently rounded or rewritten. Failed and cancelled valid rows still enter the queue, run for `actual_minutes`, and contribute to wait and cost metrics.

Run replay:

```bash
curl -X POST http://localhost:8000/api/replay \\
  -H 'Content-Type: application/json' \\
  -d '{"policy":"fair","idle_timeout_minutes":10}'
```

## Tests

```bash
cd backend
pytest -q
```

## Design limitations / next steps

This is a time-boxed take-home implementation. Before production, I would add database migrations (Alembic), transactional row locking around scheduling to prevent two API workers allocating the same GPUs, durable retry/backoff state instead of process-local launch-attempt counters, stricter provider capacity-burst simulation, full cost ledger entries per billing interval, background scheduler workers, authentication/RBAC, structured metrics, and a real interruptible-node eviction workflow. I would also add integration tests for restart recovery, launch failure bursts, 10-node saturation, fairness under sustained load, and cancellation races.

## AI/tool disclosure

AI assistance (ChatGPT) was used to help scaffold and review the implementation and documentation. The candidate should review, run, test, and understand every file before submission, and disclose the actual time spent and any changes made.

## Baseline trace result (this implementation)

Using the supplied CSV, 492 rows pass the GPU-size rule and 2 are rejected (row 88 requests 3 GPUs; row 395 requests 16 GPUs). With a 10-minute idle timeout, the deterministic simulator currently produces:

| Metric | Team-aware fair | Priority FIFO |
|---|---:|---:|
| Total node cost | $3,447.67 | $3,457.88 |
| Platform idle/unallocated cost | $1,174.86 | $1,189.46 |
| Nodes launched | 356 | 339 |

Wait time percentiles (minutes):

| Team | Fair p50 | Fair p90 | Fair p95 | FIFO p50 | FIFO p90 | FIFO p95 |
|---|---:|---:|---:|---:|---:|---:|
| forecast | 0.0 | 5.7 | 7.0 | 0.0 | 0.0 | 4.7 |
| nlp | 0.0 | 7.0 | 8.9 | 0.0 | 6.0 | 7.0 |
| platform | 0.0 | 6.2 | 40.6 | 0.0 | 30.8 | 68.8 |
| speech | 4.0 | 7.0 | 8.8 | 4.0 | 7.0 | 8.0 |
| vision | 34.0 | 97.7 | 110.9 | 34.0 | 96.7 | 109.7 |

Interpretation: in this particular trace, team-aware ordering slightly reduces total cost and substantially improves platform's p90/p95 wait, while vision remains the dominant source of queueing delay. The comparison is illustrative rather than a universal policy claim. Re-run after changing the scheduler or simulator; the API returns the current computed values.

## Candidate time log (complete before submission)

- Started: [enter actual date/time]
- Finished: [enter actual date/time]
- Total hands-on time, including AI-tool use: [enter actual duration]
- Work intentionally left out: interruptible-node eviction, Alembic migrations, production-grade multi-worker locking, and deeper frontend integration tests.
