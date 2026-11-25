"""Validation-only adapter from finalized windows to the real evaluate_rules().

Uses a separate existing StateStore per (run_id, user_id), so unchanged
rules.py (which expects user_id for history) cannot mix history across runs.
No Kafka producer; intended for isolated P0 tests only.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple

from rules import evaluate_rules
from state_store import StateStore


class TemporalRuleEvaluator:
    def __init__(self, config: Dict[str, Any], min_event_count: int = 2):
        self.config = config
        self.min_event_count = min_event_count
        self.states: Dict[Tuple[str, str], StateStore] = {}
        self.last_start: Dict[Tuple[str, str], int] = {}
        self.evaluated_count = 0
        self.low_count_rejected = 0
        self.results: List[Dict[str, Any]] = []

    def accept_finalized(self, event: Dict[str, Any]) -> Dict[str, Any]:
        run_id, user_id = str(event["run_id"]), str(event["user_id"])
        group = (run_id, user_id)
        start = int(event["window_start_ms"])
        end = int(event["window_end_ms"])
        if end <= start:
            raise ValueError(f"invalid window: {group} {start} {end}")
        if int(event["event_count"]) < self.min_event_count:
            self.low_count_rejected += 1
            raise ValueError("low-count window must be filtered before semantic evaluation")
        if start <= self.last_start.get(group, -1):
            raise ValueError(
                "non-increasing / duplicate finalized window for "
                f"{group}: previous start={self.last_start.get(group)}, got={start}"
            )
        self.last_start[group] = start
        if group not in self.states:
            self.states[group] = StateStore(self.config)
        # evaluate_rules() mutates history by calling state_store.add_history().
        # Using a distinct store per group prevents cross-run contamination.
        result = evaluate_rules(event, self.config, self.states[group])
        self.evaluated_count += 1
        data = {
            "run_id": run_id,
            "user_id": user_id,
            "window_start_ms": start,
            "window_end_ms": end,
            "event_count": int(event["event_count"]),
            "craving_avg": float(event["craving_avg"]),
            "stress_avg": float(event["stress_avg"]),
            "motivation_avg": float(event["motivation_avg"]),
            "self_efficacy_avg": float(event["self_efficacy_avg"]),
            "dominant_type": result["semantic_type"] if result else None,
            "dominant_rule": result["rule_id"] if result else None,
            "all_candidates": result.get("all_candidates", []) if result else [],
            "routing_hint": result.get("routing_hint") if result else None,
        }
        self.results.append(data)
        return data
