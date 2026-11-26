#!/usr/bin/env python3
"""P1-T02C: read-only factorial ablation of the *offline* scheduler model.

Requires p1_scheduler_baseline.py in the same experiments/ directory and the
frozen nine P1-T02B workloads and reports. Does not contact Kafka, Docker,
Ollama, or the live scheduler. Uses the project's exact scheduler score function.
"""
from __future__ import annotations

import argparse
import copy
import csv
import hashlib
import json
from pathlib import Path
from statistics import mean

import p1_scheduler_baseline as p1

SCENARIOS = (
    "priority_only",
    "hybrid_full",
    "hybrid_without_low_drop",
    "hybrid_without_cooldown",
    "hybrid_without_both",
)


def scenario_config(name: str, base: dict):
    if name not in SCENARIOS:
        raise ValueError(name)
    cfg = copy.deepcopy(base)
    policy = "priority_only" if name == "priority_only" else "hybrid_admission"
    if name in {"hybrid_without_low_drop", "hybrid_without_both"}:
        cfg["DROP_LOW_ALWAYS"] = False
    if name in {"hybrid_without_cooldown", "hybrid_without_both"}:
        cfg["ENABLE_USER_COOLDOWN"] = False
    return policy, cfg


def summary_metrics(result: dict) -> dict:
    return {
        "completed": result["completed_on_time"],
        "completed_late": result["completed_late"],
        "completion_rate": result["completion_rate"],
        "high_severity_on_time_rate": result["high_severity_on_time_rate"],
        "low_severity_on_time_rate": result["low_severity_on_time_rate"],
        "p95_completed_e2e_ms": result["completed_e2e_latency"]["p95_ms"],
        "peak_waiting": result["peak_waiting"],
        "statuses": result["statuses"],
        "accounted_for": result["accounted_for"],
    }


def evaluate_workload(events: list, base_cfg: dict, score_func) -> dict:
    out = {}
    for name in SCENARIOS:
        policy, cfg = scenario_config(name, base_cfg)
        result = p1.simulate(events, policy, cfg, score_func)
        if not result["accounted_for"]:
            raise AssertionError(f"Event conservation failure: {name}")
        out[name] = summary_metrics(result)
    return out


def validate_against_frozen_report(metrics: dict, report: dict, digest: str, score_meta: dict):
    if report.get("workload_sha256") != digest:
        raise AssertionError("Frozen report/workload digest mismatch")
    if report.get("source", {}).get("scheduler_source_sha256") != score_meta["scheduler_source_sha256"]:
        raise AssertionError("Scheduler source changed since original baseline")
    for new, old in (("priority_only", "priority_only"), ("hybrid_full", "hybrid_admission")):
        fresh = metrics[new]
        saved = report["policies"][old]
        for field, original in (
            ("completed", saved["completed_on_time"]),
            ("completed_late", saved["completed_late"]),
            ("completion_rate", saved["completion_rate"]),
            ("high_severity_on_time_rate", saved["high_severity_on_time_rate"]),
            ("p95_completed_e2e_ms", saved["completed_e2e_latency"]["p95_ms"]),
            ("statuses", saved["statuses"]),
        ):
            if fresh[field] != original:
                raise AssertionError(f"Frozen result mismatch for {new}.{field}: {fresh[field]} != {original}")


def run_sweep(sweep_dir: Path, rates: list[int], seeds: list[int],
              base_cfg: dict, score_func, score_meta: dict, compose_sha: str) -> dict:
    runs = []
    for rate in rates:
        for seed in seeds:
            stem = f"r{rate}_s{seed}"
            workload_path = sweep_dir / f"workload_{stem}.jsonl"
            report_path = sweep_dir / f"result_{stem}.json"
            if not workload_path.is_file() or not report_path.is_file():
                raise FileNotFoundError(f"Need frozen workload AND report for {stem}: {workload_path}, {report_path}")
            events = [json.loads(line) for line in workload_path.read_text(encoding="utf-8").splitlines() if line.strip()]
            if len(events) != 240:
                raise AssertionError(f"Expected 240 input events in {stem}, got {len(events)}")
            report = json.loads(report_path.read_text(encoding="utf-8"))
            digest = p1.dataset_digest(p1.validate_events(events))
            if report.get("compose_sha256") != compose_sha:
                raise AssertionError(f"Compose file differs from frozen result for {stem}")
            if report.get("config") != base_cfg:
                raise AssertionError(f"Compose parsed values differ from frozen result for {stem}")
            metrics = evaluate_workload(events, base_cfg, score_func)
            validate_against_frozen_report(metrics, report, digest, score_meta)
            runs.append({"rate": rate, "seed": seed, "input_digest": digest, "n": len(events), "scenarios": metrics})
    aggregates = []
    for rate in rates:
        selected = [r for r in runs if r["rate"] == rate]
        for name in SCENARIOS:
            outcomes = [r["scenarios"][name] for r in selected]
            priority = [r["scenarios"]["priority_only"] for r in selected]
            def avg(field):
                vals = [x[field] for x in outcomes]
                return round(mean(vals), 6) if None not in vals else None
            aggregates.append({
                "rate": rate, "scenario": name, "seeds": len(selected),
                "mean_completion_rate_pct": round(avg("completion_rate") * 100, 3),
                "mean_high_on_time_rate_pct": round(avg("high_severity_on_time_rate") * 100, 3),
                "mean_p95_completed_ms": round(avg("p95_completed_e2e_ms"), 3),
                "high_delta_vs_priority_pp": round(mean((a["high_severity_on_time_rate"] - b["high_severity_on_time_rate"]) * 100 for a,b in zip(outcomes, priority)), 3),
                "completion_delta_vs_priority_pp": round(mean((a["completion_rate"] - b["completion_rate"]) * 100 for a,b in zip(outcomes, priority)), 3),
                "max_peak_waiting": max(x["peak_waiting"] for x in outcomes),
                "all_accounted_for": all(x["accounted_for"] for x in outcomes),
                "total_drop_low": sum(x["statuses"].get("DROP_LOW",0) for x in outcomes),
                "total_drop_medium_pressure": sum(x["statuses"].get("DROP_MEDIUM_PRESSURE",0) for x in outcomes),
                "total_drop_rate_limit": sum(x["statuses"].get("DROP_RATE_LIMIT",0) for x in outcomes),
            })
    return {"schema": "p1-t02c-offline-admission-ablation-v1", "interpretation": "Deterministic offline simulation, NOT observed Kafka or LLM latency", "source_sha256": score_meta["scheduler_source_sha256"], "compose_sha256": compose_sha, "runs": runs, "aggregates": aggregates}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--sweep-dir", default="runs/p1_load_sweep")
    ap.add_argument("--compose", default="docker-compose.yml")
    ap.add_argument("--scheduler-source", default="llm_reasoner/reasoning_scheduler.py")
    ap.add_argument("--output", default="runs/p1_load_sweep/p1_t02c_ablation.json")
    args = ap.parse_args()
    compose_path = Path(args.compose)
    cfg = p1.get_compose_config(compose_path)
    score_func, score_meta = p1.load_project_score(args.scheduler_source)
    report = run_sweep(Path(args.sweep_dir), [1,3,6], [41,42,43], cfg, score_func, score_meta, hashlib.sha256(compose_path.read_bytes()).hexdigest())
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    csv_path = out.with_suffix(".csv")
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        columns = list(report["aggregates"][0])
        writer = csv.DictWriter(fh, fieldnames=columns)
        writer.writeheader()
        writer.writerows(report["aggregates"])
    for row in report["aggregates"]:
        print("P1_ABLATION_RESULT", p1.canonical(row))
    print("P1_ABLATION_REPORT", out)
    print("P1_ABLATION_CSV", csv_path)

if __name__ == "__main__":
    main()
