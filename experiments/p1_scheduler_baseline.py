#!/usr/bin/env python3
"""P1-T02: read-only, deterministic scheduler *model* baseline.

No Kafka, Ollama, Docker, or scheduler service is contacted. This is a
controlled policy experiment, NOT an end-to-end benchmark of the deployed
pipeline. Priority scoring is loaded verbatim from the project scheduler AST.
"""
from __future__ import annotations

import argparse
import ast
import hashlib
import heapq
import json
import math
import random
import re
from collections import Counter, deque
from pathlib import Path
from statistics import mean
from typing import Any, Dict

POLICIES = ("fifo", "priority_only", "hybrid_admission")
SEVERITIES = ("VERY_HIGH", "HIGH", "MEDIUM", "LOW")
TYPES = (
    "COMBINED_RELAPSE_RISK", "RISING_STRESS_TRAJECTORY",
    "RISING_CRAVING_TRAJECTORY", "ELEVATED_STRESS",
    "ELEVATED_CRAVING", "LOW_MOTIVATION", "LOW_SELF_EFFICACY",
)
DEFAULTS = {
    "COALESCE_SEC": 0.1, "MAX_PENDING": 256, "MAX_PENDING_PER_USER": 5,
    "MAX_LLM_REQUESTS_PER_SEC": 3.0, "DROP_MEDIUM_WHEN_PENDING_GE": 64,
    "USER_COOLDOWN_SEC": 1.0, "DROP_LOW_ALWAYS": True,
    "ENABLE_PRIORITY_FILTER": True, "ENABLE_USER_COOLDOWN": True,
    "MAX_WORKERS": 2, "MAX_REQUEST_AGE_MS": 5000,
}


def find_path(relative: str, alternatives=()):
    for candidate in (relative, *alternatives):
        p = Path(candidate)
        if p.exists():
            return p
    raise FileNotFoundError(f"Missing {relative}; run from project root or supply explicit path")


def get_compose_config(path: str | Path) -> dict:
    """Read only needed scalar fields in the named Compose services; no YAML dependency.

    This intentionally rejects missing required values rather than pretending
    source-code defaults are the active Compose configuration.
    """
    text = Path(path).read_text(encoding="utf-8")
    blocks = {}
    section = None
    for line in text.splitlines():
        m = re.match(r"^  ([a-zA-Z_][\w-]*):\s*$", line)
        if m:
            section = m.group(1)
            blocks[section] = []
        elif section:
            blocks[section].append(line)
    if not all(s in blocks for s in ("reasoning_scheduler", "llm_reasoner")):
        raise ValueError("Compose missing reasoning_scheduler or llm_reasoner")
    conf = dict(DEFAULTS)
    mapping = (("reasoning_scheduler", "COALESCE_SEC"),
               ("reasoning_scheduler", "MAX_PENDING"),
               ("reasoning_scheduler", "MAX_PENDING_PER_USER"),
               ("reasoning_scheduler", "MAX_LLM_REQUESTS_PER_SEC"),
               ("reasoning_scheduler", "DROP_MEDIUM_WHEN_PENDING_GE"),
               ("reasoning_scheduler", "USER_COOLDOWN_SEC"),
               ("reasoning_scheduler", "DROP_LOW_ALWAYS"),
               ("reasoning_scheduler", "ENABLE_PRIORITY_FILTER"),
               ("reasoning_scheduler", "ENABLE_USER_COOLDOWN"),
               ("llm_reasoner", "MAX_WORKERS"),
               ("llm_reasoner", "MAX_REQUEST_AGE_MS"))
    for service, key in mapping:
        vals = re.findall(r"^\s{6,}" + re.escape(key) + r":\s*(.*?)\s*$",
                          "\n".join(blocks[service]), re.M)
        if len(vals) != 1:
            raise ValueError(f"Compose {service}.{key}: expected one value, got {vals}")
        value = vals[0].strip().strip('"').strip("'")
        if isinstance(DEFAULTS[key], bool):
            if value.lower() not in ("true", "false"):
                raise ValueError(f"Invalid boolean: {key}={value}")
            conf[key] = value.lower() == "true"
        elif isinstance(DEFAULTS[key], int):
            conf[key] = int(value)
        else:
            conf[key] = float(value)
    return conf


def load_project_score(path: str | Path):
    """Extract *exact production function body* without importing Kafka.

    Both the SHA-256 of the source file and the function's line range are
    retained in results. No reimplementation of the scoring algorithm.
    """
    source = Path(path).read_text(encoding="utf-8")
    parsed = ast.parse(source, filename=str(path))
    candidates = [n for n in parsed.body if isinstance(n, ast.FunctionDef)
                  and n.name == "compute_priority_score"]
    if len(candidates) != 1:
        raise ValueError("Missing or ambiguous compute_priority_score in scheduler source")
    fn = candidates[0]
    module = ast.fix_missing_locations(ast.Module(body=[fn], type_ignores=[]))
    env = {"Dict": Dict, "Any": Any}
    exec(compile(module, str(path), "exec"), env)
    return env["compute_priority_score"], {
        "scheduler_source_sha256": hashlib.sha256(source.encode()).hexdigest(),
        "score_function_lines": [fn.lineno, fn.end_lineno],
    }


def canonical(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def dataset_digest(events):
    return hashlib.sha256("\n".join(canonical(e) for e in events).encode()).hexdigest()


def generate_events(n=240, users=30, rate_per_sec=15.0, seed=41,
                    service_ms=650, service_jitter_ms=250):
    if n <= 0 or users <= 0 or rate_per_sec <= 0:
        raise ValueError("n, users, rate_per_sec must be positive")
    r = random.Random(seed)
    now = 0.0
    result = []
    for i in range(n):
        # independent timestamp trace, identical across all three policies
        now += r.expovariate(rate_per_sec) * 1000
        severity = r.choices(SEVERITIES, weights=[10, 30, 40, 20], k=1)[0]
        etype = r.choice(TYPES)
        uid = f"user_{r.randrange(users):03d}"
        e = {
            "event_id": f"p1_{seed}_{i:05d}", "run_id": f"p1_{seed}",
            "user_id": uid, "arrival_ms": round(now, 4),
            "severity": severity, "semantic_type": etype,
            "evidence": {
                "craving_avg": round(r.uniform(0, 10), 4),
                "stress_avg": round(r.uniform(0, 10), 4),
                "motivation_avg": round(r.uniform(0, 10), 4),
                "self_efficacy_avg": round(r.uniform(0, 10), 4),
            },
            "service_ms": round(max(1.0, service_ms + r.uniform(-service_jitter_ms, service_jitter_ms)), 4),
        }
        result.append(e)
    return result


def validate_events(events):
    seen = set()
    for event in events:
        for key in ("event_id", "arrival_ms", "user_id", "severity", "semantic_type", "service_ms"):
            if key not in event:
                raise ValueError(f"input event missing {key}")
        eid = str(event["event_id"])
        if eid in seen:
            raise ValueError(f"duplicate event ID {eid}")
        seen.add(eid)
        if float(event["arrival_ms"]) < 0 or float(event["service_ms"]) <= 0:
            raise ValueError("arrival_ms >= 0 and service_ms > 0 required")
    return sorted(events, key=lambda e: (float(e["arrival_ms"]), str(e["event_id"])))


def coalesce_common(events, window_ms):
    """Shared deterministic coalescing before policy comparison.

    Same key as production (run/user/type/severity); sliding timer is reset on
    replacement. This is an idealized timer, not Kafka consumer poll timing.
    """
    active = {}
    flushed = []
    statuses = {}
    for e in validate_events(events):
        t = float(e["arrival_ms"])
        for key, (prev, due) in list(active.items()):
            if due <= t:
                flushed.append(dict(prev, ready_ms=due))
                del active[key]
        key = (str(e.get("run_id")), str(e["user_id"]), str(e["semantic_type"]), str(e["severity"]))
        if key in active:
            prev, _ = active[key]
            statuses[prev["event_id"]] = "COALESCED"
        active[key] = (e, t + window_ms)
    for prev, due in active.values():
        flushed.append(dict(prev, ready_ms=due))
    return sorted(flushed, key=lambda e: (e["ready_ms"], e["event_id"])), statuses


def percentile(vals, pct):
    if not vals:
        return None
    ordered = sorted(vals)
    pos = (len(ordered) - 1) * pct / 100
    low = math.floor(pos)
    high = math.ceil(pos)
    return round(ordered[low] * (high - pos) + ordered[high] * (pos - low), 4) if high != low else round(ordered[low], 4)


def stats(vals):
    return {"n": len(vals), "mean_ms": round(mean(vals), 4) if vals else None,
            "p50_ms": percentile(vals, 50), "p95_ms": percentile(vals, 95),
            "p99_ms": percentile(vals, 99)}


def simulate(events, policy, config, score_func, coalesce_ms=None,
             workers=None, admission_rate=None, deadline_ms=None):
    if policy not in POLICIES:
        raise ValueError(f"Unknown policy: {policy}")
    events = validate_events(events)
    workers = int(config["MAX_WORKERS"] if workers is None else workers)
    rate = float(config["MAX_LLM_REQUESTS_PER_SEC"] if admission_rate is None else admission_rate)
    deadline_ms = float(config["MAX_REQUEST_AGE_MS"] if deadline_ms is None else deadline_ms)
    coalesce_ms = float(config["COALESCE_SEC"] * 1000 if coalesce_ms is None else coalesce_ms)
    if workers <= 0 or rate <= 0 or coalesce_ms < 0:
        raise ValueError("workers/rate positive, coalesce_ms nonnegative")
    candidates, statuses = coalesce_common(events, coalesce_ms)
    detail = {k: {"status": v} for k, v in statuses.items()}
    waiting = []
    inflight = []
    recent_starts = deque()
    last_user_start = {}
    current = 0.0
    index = 0
    sequence = 0
    peak_waiting = 0
    dispatch_order = []
    epsilon = 1e-7
    guard = 0

    def finish_until(now):
        nonlocal inflight
        while inflight and inflight[0][0] <= now + epsilon:
            end, _, e, started = heapq.heappop(inflight)
            late = end - float(e["arrival_ms"]) > deadline_ms
            status = "FINISHED_LATE" if late else "COMPLETED"
            detail[e["event_id"]] = {
                "status": status, "arrival_ms": e["arrival_ms"],
                "start_ms": round(started, 4), "finish_ms": round(end, 4),
                "queue_wait_ms": round(started - float(e["ready_ms"]), 4),
                "end_to_end_ms": round(end - float(e["arrival_ms"]), 4),
            }

    while index < len(candidates) or waiting or inflight:
        guard += 1
        if guard > 100000:
            raise RuntimeError("simulation did not converge")
        next_ready = float(candidates[index]["ready_ms"]) if index < len(candidates) else float("inf")
        next_done = inflight[0][0] if inflight else float("inf")
        if not waiting or len(inflight) >= workers:
            current = max(current, min(next_ready, next_done))
        finish_until(current)

        while index < len(candidates) and float(candidates[index]["ready_ms"]) <= current + epsilon:
            e = candidates[index]
            index += 1
            sev = str(e["severity"]).upper()
            if policy == "hybrid_admission" and config["ENABLE_PRIORITY_FILTER"]:
                if sev == "LOW" and config["DROP_LOW_ALWAYS"]:
                    detail[e["event_id"]] = {"status": "DROP_LOW"}
                    continue
                if sev == "MEDIUM" and len(waiting) >= config["DROP_MEDIUM_WHEN_PENDING_GE"]:
                    detail[e["event_id"]] = {"status": "DROP_MEDIUM_PRESSURE"}
                    continue
            if len(waiting) >= int(config["MAX_PENDING"]):
                detail[e["event_id"]] = {"status": "DROP_OVERFLOW"}
                continue
            if sum(1 for w in waiting if w["user_id"] == e["user_id"]) >= int(config["MAX_PENDING_PER_USER"]):
                detail[e["event_id"]] = {"status": "DROP_PER_USER"}
                continue
            waiting.append(e)
            peak_waiting = max(peak_waiting, len(waiting))

        while waiting and len(inflight) < workers:
            eligible = []
            next_cooldown = float("inf")
            for w in waiting:
                if policy == "hybrid_admission" and config["ENABLE_USER_COOLDOWN"]:
                    due = last_user_start.get(w["user_id"], float("-inf")) + config["USER_COOLDOWN_SEC"] * 1000
                    if due > current + epsilon:
                        next_cooldown = min(next_cooldown, due)
                        continue
                eligible.append(w)
            if not eligible:
                current = max(current, min(next_cooldown, next_ready, next_done))
                break
            if policy == "fifo":
                selected = min(eligible, key=lambda w: (w["ready_ms"], w["event_id"]))
            else:
                selected = min(eligible, key=lambda w: (
                    -score_func(w, max(0., (current - w["arrival_ms"]) / 1000)),
                    w["ready_ms"], w["event_id"]))
            waiting.remove(selected)
            while recent_starts and recent_starts[0] <= current - 1000:
                recent_starts.popleft()
            if len(recent_starts) >= rate:
                detail[selected["event_id"]] = {"status": "DROP_RATE_LIMIT"}
                continue
            started = current
            recent_starts.append(started)
            last_user_start[selected["user_id"]] = started
            sequence += 1
            end = started + float(selected["service_ms"])
            heapq.heappush(inflight, (end, sequence, selected, started))
            dispatch_order.append(selected["event_id"])

        if waiting and len(inflight) < workers:
            # Advance when all items are in hybrid cooldown; do not spin.
            next_cooldown = min((last_user_start.get(w["user_id"], float("-inf")) + config["USER_COOLDOWN_SEC"]*1000
                                 for w in waiting), default=float("inf"))
            if policy == "hybrid_admission":
                future = min((v for v in (next_ready, next_done, next_cooldown) if v > current + epsilon), default=float("inf"))
                if future == float("inf"):
                    raise RuntimeError("No way to advance cooldown state")
                current = future
            else:
                raise RuntimeError("Unexpected scheduler deadlock")

    if len(detail) != len(events):
        raise AssertionError(f"Lost records: got {len(detail)} / {len(events)}")
    counter = Counter(d["status"] for d in detail.values())
    finished_ids = [eid for eid, d in detail.items() if d["status"] in ("COMPLETED", "FINISHED_LATE")]
    e2e = [detail[i]["end_to_end_ms"] for i in finished_ids]
    waits = [detail[i]["queue_wait_ms"] for i in finished_ids]
    by_id = {e["event_id"]: e for e in events}
    high = [e for e in events if e["severity"] in ("HIGH", "VERY_HIGH")]
    high_met = sum(detail[e["event_id"]]["status"] == "COMPLETED" for e in high)
    low = [e for e in events if e["severity"] == "LOW"]
    low_completed = sum(detail[e["event_id"]]["status"] == "COMPLETED" for e in low)
    n = len(events)
    return {
        "policy": policy, "input_count": n, "input_digest": dataset_digest(events),
        "statuses": dict(sorted(counter.items())), "accounted_for": len(detail) == n,
        "coalesced": counter["COALESCED"], "dispatched": len(dispatch_order),
        "completed_on_time": counter["COMPLETED"], "completed_late": counter["FINISHED_LATE"],
        "unfinished_fraction": round((n - counter["COMPLETED"] - counter["FINISHED_LATE"]) / n, 6),
        "completion_rate": round(counter["COMPLETED"] / n, 6),
        "high_severity_arrivals": len(high), "high_severity_on_time": high_met,
        "high_severity_on_time_rate": round(high_met / len(high), 6) if high else None,
        "low_severity_arrivals": len(low), "low_severity_on_time": low_completed,
        "low_severity_on_time_rate": round(low_completed / len(low), 6) if low else None,
        "completed_e2e_latency": stats(e2e), "completed_queue_wait": stats(waits),
        "peak_waiting": peak_waiting,
        "model": {"single_fixed_route": "llm", "workers": workers,
                  "service_ms": "pre-assigned per event", "rate_per_sec": rate,
                  "deadline_ms": deadline_ms, "coalesce_ms": coalesce_ms,
                  "common_coalescing": True, "shared_worker_capacity": True},
        "dispatch_sequence_first_15": dispatch_order[:15],
        "outcomes": detail,
    }


def run_suite(events, config, score_func, **kwargs):
    results = {p: simulate(events, p, config, score_func, **kwargs) for p in POLICIES}
    ds = set(r["input_digest"] for r in results.values())
    if len(ds) != 1 or not all(r["accounted_for"] for r in results.values()):
        raise AssertionError("Policy comparison invalid: differing input or lost events")
    return results


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--execute", action="store_true", help="Run offline simulation (default: print plan)")
    ap.add_argument("--compose", default="docker-compose.yml")
    ap.add_argument("--scheduler-source", default="llm_reasoner/reasoning_scheduler.py")
    ap.add_argument("--input-jsonl", help="Read a frozen workload (one JSON event per line)")
    ap.add_argument("--write-input", help="Save generated workload as JSONL")
    ap.add_argument("--output", default="runs/p1_scheduler_baseline_preview.json")
    ap.add_argument("--seed", type=int, default=41)
    ap.add_argument("--n", type=int, default=240)
    ap.add_argument("--users", type=int, default=30)
    ap.add_argument("--arrival-rate", type=float, default=15.0)
    ap.add_argument("--service-ms", type=float, default=650.0)
    ap.add_argument("--service-jitter-ms", type=float, default=250.0)
    args = ap.parse_args()
    cfg = get_compose_config(args.compose)
    score_func, score_prov = load_project_score(args.scheduler_source)
    if args.input_jsonl:
        events = [json.loads(line) for line in Path(args.input_jsonl).read_text().splitlines() if line.strip()]
    else:
        events = generate_events(args.n, args.users, args.arrival_rate, args.seed,
                                 args.service_ms, args.service_jitter_ms)
    events = validate_events(events)
    print("P1_CONFIG", canonical({k: cfg[k] for k in sorted(cfg)}))
    print("P1_INPUT", canonical({"events": len(events), "digest": dataset_digest(events),
                                 "source_sha256": score_prov["scheduler_source_sha256"]}))
    if not args.execute:
        print("P1_DRY_RUN: no simulation executed, no Kafka/Docker calls; use --execute")
        return
    if args.write_input:
        p = Path(args.write_input)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("\n".join(canonical(e) for e in events) + "\n", encoding="utf-8")
        print("P1_WORKLOAD", str(p))
    results = run_suite(events, cfg, score_func)
    report = {
        "schema": "p1-admission-ordering-simulation-v1", "source": score_prov,
        "compose_sha256": hashlib.sha256(Path(args.compose).read_bytes()).hexdigest(),
        "compose_path": str(args.compose), "config": cfg,
        "workload_sha256": dataset_digest(events), "synthetic": not bool(args.input_jsonl),
        "interpretation": "OFFLINE deterministic queue/admission model, NOT observed LLM/Kafka latency",
        "policies": results,
    }
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
    for p in POLICIES:
        r = results[p]
        print("P1_POLICY_RESULT", canonical({"policy": p, "completion_rate": r["completion_rate"],
              "high_severity_on_time_rate": r["high_severity_on_time_rate"],
              "completed_e2e_p95_ms": r["completed_e2e_latency"]["p95_ms"],
              "completed": r["completed_on_time"], "dropped": sum(v for k,v in r["statuses"].items() if k.startswith("DROP_")),
              "accounted_for": r["accounted_for"]}))
    print("P1_REPORT", str(out))


if __name__ == "__main__":
    main()
