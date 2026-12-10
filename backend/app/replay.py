"""Deterministic, virtual-time replay of the supplied synthetic trace."""
from collections import defaultdict
from datetime import datetime, timedelta
import csv
import math
import random

RATES = {1: ("gpu-s", 1.0), 4: ("gpu-m", 4.5), 8: ("gpu-l", 8.5)}
VALID_GPUS = {1, 2, 4, 8}
PRIORITY = {"high": 0, "normal": 1, "low": 2}


def percentile(values, p):
    if not values:
        return 0.0
    vals = sorted(values)
    pos = (len(vals) - 1) * p
    lo, hi = math.floor(pos), math.ceil(pos)
    return vals[lo] if lo == hi else vals[lo] * (hi - pos) + vals[hi] * (pos - lo)


def _parse_rows(csv_path):
    accepted, anomalies = [], []
    with open(csv_path, newline="", encoding="utf-8-sig") as handle:
        for row_number, row in enumerate(csv.DictReader(handle), start=2):
            try:
                gpus = int(row["gpus"])
                estimate, actual = int(row["estimated_minutes"]), int(row["actual_minutes"])
                submitted = datetime.fromisoformat(row["submitted_at"].replace("Z", "+00:00")).replace(tzinfo=None)
                priority = row["priority"].strip().lower()
                outcome = row["outcome"].strip().lower()
                if gpus not in VALID_GPUS:
                    raise ValueError(f"unsupported GPU request: {gpus}")
                if estimate <= 0 or actual < 0:
                    raise ValueError("duration must be positive (estimate) and non-negative (actual)")
                if priority not in PRIORITY:
                    raise ValueError(f"unknown priority: {priority}")
                if outcome not in {"succeeded", "failed", "cancelled"}:
                    raise ValueError(f"unknown outcome: {outcome}")
                accepted.append({"id": row_number, "row": row_number, "team": row["team"].strip(),
                    "gpus": gpus, "estimate": estimate, "actual": actual, "priority": priority,
                    "outcome": outcome, "submit": submitted, "status": "queued", "node": None,
                    "start": None, "first_start": None, "end": None, "finish": None, "retry_at": 0, "attempts": 0, "runs": []})
            except (KeyError, TypeError, ValueError) as exc:
                anomalies.append({"row": row_number, "reason": str(exc)})
    return accepted, anomalies


def replay_trace(csv_path: str, policy: str = "fair", idle_timeout: int = 10, include_interruptible: bool = False):
    jobs, anomalies = _parse_rows(csv_path)
    if not jobs:
        return {"policy": policy, "accepted_jobs": 0, "rejected_rows": len(anomalies), "anomalies": anomalies,
                "teams": {}, "total_cost": 0.0, "platform_idle_cost": 0.0}
    jobs.sort(key=lambda j: (j["submit"], j["id"]))
    start = min(j["submit"] for j in jobs).replace(second=0, microsecond=0)
    max_runtime = max(j["actual"] for j in jobs)
    horizon_dt = max(j["submit"] for j in jobs) + timedelta(minutes=max_runtime + 30 + 15)
    horizon = max(1, int((horizon_dt - start).total_seconds() // 60) + 1)
    nodes, launch_count = [], 0
    max_concurrent_nodes = 0
    team_last_served = {}

    for minute in range(horizon):
        now = start + timedelta(minutes=minute)
        for node in nodes:
            if node["status"] == "provisioning":
                if node["will_fail"] and minute >= node["fail_at"]:
                    node["status"], node["end"] = "failed", minute
                elif minute >= node["ready_at"]:
                    node["status"], node["idle_since"] = "ready", minute
        for job in jobs:
            if job["status"] == "running" and minute >= job["finish"]:
                job["status"], job["end"] = job["outcome"], job["finish"]
                if job["runs"] and job["runs"][-1]["end"] is None:
                    job["runs"][-1]["end"] = job["finish"]

        for node in nodes:
            if node["status"] == "ready":
                active = [j for j in jobs if j["status"] == "running" and j["node"] == node["id"]]
                if active:
                    node["idle_since"] = None
                else:
                    if node["idle_since"] is None:
                        node["idle_since"] = minute
                    if minute - node["idle_since"] >= idle_timeout:
                        node["status"], node["end"] = "terminated", minute

        # Interruptible nodes are reclaimed with two minutes' notice, at 5% per node-hour.
        if include_interruptible:
            for node in nodes:
                if node.get("interruptible") and node["status"] == "ready" and node.get("eviction_at") is None:
                    elapsed = minute - node["start"]
                    if elapsed > 0 and elapsed % 60 == 0:
                        rng = random.Random(f"eviction:{node['id']}:{elapsed // 60}")
                        if rng.random() < .05:
                            node["eviction_at"] = minute + 2
                if node["status"] == "ready" and node.get("eviction_at") is not None and minute >= node["eviction_at"]:
                    for job in jobs:
                        if job["status"] == "running" and job["node"] == node["id"]:
                            if job["runs"] and job["runs"][-1]["end"] is None:
                                job["runs"][-1]["end"] = minute
                            job.update(status="queued", node=None, start=None, finish=None, retry_at=minute)
                    node["status"], node["end"] = "terminated", minute

        queued = [j for j in jobs if j["status"] == "queued" and j["submit"] <= now]
        while queued:
            if policy == "fair":
                queued.sort(key=lambda j: (PRIORITY[j["priority"]], team_last_served.get(j["team"], 0), j["submit"], j["id"]))
            else:
                queued.sort(key=lambda j: (PRIORITY[j["priority"]], j["submit"], j["id"]))
            job = queued.pop(0)
            ready_nodes = sorted((n for n in nodes if n["status"] == "ready" and n.get("eviction_at") is None), key=lambda n: (n["gpus"], n["rate"]))
            candidate = next((n for n in ready_nodes if (n.get("tenant_team") is None or n["tenant_team"] == job["team"])
                and n["gpus"] - sum(
                x["gpus"] for x in jobs if x["status"] == "running" and x["node"] == n["id"]) >= job["gpus"]), None)
            if candidate:
                job.update(node=candidate["id"], status="running", start=minute, finish=minute + job["actual"])
                if job["first_start"] is None:
                    job["first_start"] = minute
                job["runs"].append({"node": candidate["id"], "start": minute, "end": None})
                team_last_served[job["team"]] = max(team_last_served.values(), default=0) + 1
                continue

            # Retry backoff delays another provider request, never placement on ready capacity.
            if minute < job["retry_at"]:
                continue
            alive = [n for n in nodes if n["status"] in ("ready", "provisioning")]
            if len(alive) >= 10:
                continue
            team_nodes = [n for n in alive if n.get("tenant_team") in (None, job["team"])
                          and (n["status"] != "ready" or n.get("eviction_at") is None)]
            team_demand = sum(x["gpus"] for x in jobs if x["status"] == "queued" and x["team"] == job["team"])
            team_capacity = 0
            for node in team_nodes:
                if node["status"] == "provisioning":
                    team_capacity += node["gpus"]
                else:
                    used = sum(x["gpus"] for x in jobs if x["status"] == "running" and x["node"] == node["id"])
                    team_capacity += node["gpus"] - used
            remaining_demand = max(0, team_demand - team_capacity)
            compatible_warm = any(n["status"] == "provisioning" and n["gpus"] >= job["gpus"]
                and n.get("tenant_team") in (None, job["team"]) for n in team_nodes)
            if compatible_warm and remaining_demand <= 0:
                continue
            if remaining_demand <= 0:
                remaining_demand = job["gpus"]
            target_gpus = max(job["gpus"], remaining_demand)
            capacity = 8 if target_gpus >= 6 else (4 if target_gpus >= 2 else 1)
            launch_count += 1
            job["attempts"] += 1
            if launch_count > 1 and launch_count % 41 in (0, 1):
                job["retry_at"] = minute + min(30, 2 ** min(job["attempts"], 5))
                team_last_served[job["team"]] = max(team_last_served.values(), default=0) + 1
                continue
            rng = random.Random(f"trace:{launch_count}:{minute}")
            startup = rng.randint(4, 8)
            fail = rng.random() < .03
            rate = RATES[capacity][1] * (0.35 if include_interruptible else 1.0)
            nodes.append({"id": launch_count, "gpus": capacity, "rate": rate, "start": minute,
                "ready_at": minute + startup, "fail_at": minute + 15 if fail else 10**12,
                "will_fail": fail, "status": "provisioning", "end": None, "idle_since": None,
                "interruptible": include_interruptible, "eviction_at": None, "tenant_team": job["team"]})
            job["retry_at"] = minute + 9
            team_last_served[job["team"]] = max(team_last_served.values(), default=0) + 1
        max_concurrent_nodes = max(max_concurrent_nodes, sum(n["status"] in ("ready", "provisioning") for n in nodes))

    # Jobs that never started have a right-censored wait measured to the replay horizon.
    waits = defaultdict(list)
    for job in jobs:
        waited = (job["first_start"] if job["first_start"] is not None else horizon) - int((job["submit"] - start).total_seconds() // 60)
        waits[job["team"]].append(max(0, waited))

    team_cost, team_gpu_seconds = defaultdict(float), defaultdict(int)
    total_cost = platform_idle_cost = 0.0
    for node in nodes:
        node_end = node["end"] if node["end"] is not None else horizon
        billed_minutes = max(10, node_end - node["start"])
        node_cost = billed_minutes / 60 * node["rate"]
        total_cost += node_cost
        usage = defaultdict(int)
        for job in jobs:
            for run in job["runs"]:
                if run["node"] == node["id"]:
                    runtime = max(0, (run["end"] if run["end"] is not None else horizon) - run["start"])
                    gpu_seconds = runtime * 60 * job["gpus"]
                    usage[job["team"]] += gpu_seconds
                    team_gpu_seconds[job["team"]] += gpu_seconds
        used_gpu_seconds = sum(usage.values())
        allocatable = node_cost * min(1.0, used_gpu_seconds / max(1, node["gpus"] * billed_minutes * 60))
        if used_gpu_seconds:
            for team, amount in usage.items():
                team_cost[team] += allocatable * amount / used_gpu_seconds
        platform_idle_cost += node_cost - allocatable

    teams = {}
    for team in sorted({j["team"] for j in jobs}):
        team_jobs = [j for j in jobs if j["team"] == team]
        vals = waits[team]
        teams[team] = {"jobs": len(team_jobs), "started_jobs": sum(j["first_start"] is not None for j in team_jobs),
            "queued_at_end": sum(j["status"] == "queued" for j in team_jobs),
            "succeeded_jobs": sum(j["status"] == "succeeded" for j in team_jobs),
            "failed_jobs": sum(j["status"] == "failed" for j in team_jobs),
            "cancelled_jobs": sum(j["status"] == "cancelled" for j in team_jobs),
            "wait_p50_minutes": round(percentile(vals, .50), 2),
            "wait_p90_minutes": round(percentile(vals, .90), 2),
            "wait_p95_minutes": round(percentile(vals, .95), 2),
            "gpu_hours": round(team_gpu_seconds[team] / 3600, 4),
            "allocated_cost": round(team_cost[team], 2)}
    return {"policy": policy, "accepted_jobs": len(jobs), "rejected_rows": len(anomalies), "anomalies": anomalies,
        "teams": teams, "total_nodes": len(nodes), "max_concurrent_nodes": max_concurrent_nodes, "total_cost": round(total_cost, 2),
        "platform_idle_cost": round(platform_idle_cost, 2), "launch_attempts": launch_count,
        "interruptible_enabled": include_interruptible,
        "wait_definition": "Start minus submission; jobs not started by the replay horizon are right-censored at the horizon.",
        "note": "Virtual minute-step replay. Invalid rows are reported and excluded; valid failed/cancelled jobs execute for actual_minutes and contribute wait and GPU-time."}
