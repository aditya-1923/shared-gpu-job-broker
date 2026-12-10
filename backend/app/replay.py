"""Deterministic week-trace simulator. Uses minute steps and never sleeps."""
from collections import defaultdict, deque
from datetime import datetime, timezone
import csv, math, random
from pathlib import Path

RATES = {1: ("gpu-s", 1.0), 4: ("gpu-m", 4.5), 8: ("gpu-l", 8.5)}
VALID_GPUS = {1, 2, 4, 8}

def percentile(values, p):
    if not values: return 0.0
    vals = sorted(values)
    k = (len(vals)-1) * p
    lo, hi = math.floor(k), math.ceil(k)
    return vals[lo] if lo == hi else vals[lo] * (hi-k) + vals[hi] * (k-lo)

def replay_trace(csv_path: str, policy: str = "fair", idle_timeout: int = 10):
    with open(csv_path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    rows.sort(key=lambda r: r["submitted_at"])
    jobs, nodes, waits = [], [], defaultdict(list)
    anomalies = []
    for i, r in enumerate(rows):
        g = int(r["gpus"])
        if g not in VALID_GPUS:
            anomalies.append({"row": i + 2, "team": r["team"], "gpus": g, "reason": "unsupported GPU request"})
            continue
        jobs.append({"id": i, "team": r["team"], "gpus": g, "estimate": int(r["estimated_minutes"]),
                     "actual": int(r["actual_minutes"]), "priority": r["priority"], "outcome": r["outcome"],
                     "submit": datetime.fromisoformat(r["submitted_at"].replace("Z", "+00:00")),
                     "status": "queued", "start": None, "end": None, "node": None})
    if not jobs: return {"policy": policy, "accepted_jobs": 0, "anomalies": anomalies, "teams": {}, "total_cost": 0, "platform_idle_cost": 0}
    start = min(j["submit"] for j in jobs).replace(second=0, microsecond=0)
    end = max(j["submit"] for j in jobs) + __import__('datetime').timedelta(minutes=2880 + 30)
    minute_count = int((end-start).total_seconds() // 60) + 1
    launch_count = 0
    for minute in range(minute_count):
        now = start + __import__('datetime').timedelta(minutes=minute)
        # Provider startup transitions and job completion.
        for n in nodes:
            if n["status"] == "provisioning" and minute >= n["ready"]: n["status"] = "ready"
            if n["status"] == "provisioning" and minute >= n["fail_at"]: n["status"] = "failed"; n["end"] = minute
        for j in jobs:
            if j["status"] == "running" and minute >= j["finish"]:
                j["status"] = j["outcome"] if j["outcome"] in ("failed", "cancelled") else "succeeded"
                j["end"] = j["finish"]
        # Reap empty nodes after timeout; idle time is charged to platform.
        for n in nodes:
            if n["status"] == "ready":
                active = [j for j in jobs if j["status"] == "running" and j["node"] == n["id"]]
                if active: n["idle_since"] = None
                else:
                    if n["idle_since"] is None: n["idle_since"] = minute
                    if minute - n["idle_since"] >= idle_timeout: n["status"] = "terminated"; n["end"] = minute
        # Schedule jobs submitted by now.
        queued = [j for j in jobs if j["status"] == "queued" and j["submit"] <= now]
        if policy == "fair":
            last = getattr(replay_trace, "_last_team", {})
            queued.sort(key=lambda j: ({"high":0,"normal":1,"low":2}[j["priority"]], last.get(j["team"], -1), j["submit"], j["id"]))
        else: queued.sort(key=lambda j: ({"high":0,"normal":1,"low":2}[j["priority"]], j["submit"], j["id"]))
        for j in queued:
            candidate = None
            for n in sorted([x for x in nodes if x["status"] == "ready"], key=lambda x:x["gpus"]):
                used = sum(x["gpus"] for x in jobs if x["status"] == "running" and x["node"] == n["id"])
                if n["gpus"] - used >= j["gpus"]: candidate = n; break
            if candidate:
                j["node"] = candidate["id"]; j["status"] = "running"; j["start"] = minute
                j["finish"] = minute + j["actual"]
                waits[j["team"]].append(minute - int((j["submit"]-start).total_seconds()//60))
                if policy == "fair": replay_trace._last_team = {**getattr(replay_trace, "_last_team", {}), j["team"]: j["id"]}
                continue
            alive = sum(1 for n in nodes if n["status"] in ("ready", "provisioning"))
            if alive >= 10: continue
            capacity = 1 if j["gpus"] == 1 else (4 if j["gpus"] <= 4 else 8)
            launch_count += 1
            # Reproducible provider failures: ~3% startup failure; bounded capacity burst.
            rng = random.Random(f"trace:{launch_count}:{minute}")
            delay = rng.randint(4,8)
            fail = rng.random() < .03
            nodes.append({"id": launch_count, "gpus":capacity,"rate":RATES[capacity][1],"start":minute,"ready":minute+delay,
                          "fail_at":minute+15 if fail else 10**9,"status":"provisioning","end":None,"idle_since":None})
    # Close remaining nodes at the simulation horizon.
    horizon = minute_count - 1
    for n in nodes:
        if n["end"] is None: n["end"] = horizon
    # Billing: elapsed node time with 10-minute minimum, per-second equivalent.
    total_cost = 0.0; team_cost = defaultdict(float); idle_cost = 0.0
    for n in nodes:
        billed_minutes = max(10, n["end"] - n["start"])
        node_cost = billed_minutes / 60 * n["rate"]
        total_cost += node_cost
        usage = defaultdict(int)
        for j in jobs:
            if j["node"] == n["id"] and j["start"] is not None:
                usage[j["team"]] += max(0, j["end"] - j["start"] if j["end"] is not None else 0) * j["gpus"]
        used_gpu_minutes = sum(usage.values())
        if used_gpu_minutes:
            # Allocate node bill by each team's share of allocated GPU-minutes; unused capacity is overhead.
            allocatable = node_cost * min(1.0, used_gpu_minutes / (n["gpus"] * billed_minutes))
            for team, amount in usage.items(): team_cost[team] += allocatable * amount / used_gpu_minutes
            idle_cost += node_cost - allocatable
        else: idle_cost += node_cost
    teams = {}
    for team in sorted({j["team"] for j in jobs}):
        vals = waits[team]
        teams[team] = {"jobs": sum(1 for j in jobs if j["team"] == team), "started_jobs":len(vals),
                       "wait_p50_minutes":round(percentile(vals,.50),2),"wait_p90_minutes":round(percentile(vals,.90),2),
                       "wait_p95_minutes":round(percentile(vals,.95),2),"allocated_cost":round(team_cost[team],2)}
    if hasattr(replay_trace, "_last_team"): del replay_trace._last_team
    return {"policy":policy,"accepted_jobs":len(jobs),"rejected_rows":len(anomalies),"anomalies":anomalies,
            "teams":teams,"total_nodes":len(nodes),"total_cost":round(total_cost,2),
            "platform_idle_cost":round(idle_cost,2),"launch_attempts":launch_count,
            "note":"Deterministic minute-step replay; unsupported GPU rows excluded. Cost is node billing with 10-minute minimum; idle/unallocated share is platform overhead."}
