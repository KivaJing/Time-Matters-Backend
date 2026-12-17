#!/usr/bin/env python3
"""T05: offline paired preferred-route sensitivity. Python standard library only."""
import argparse
import ast
import csv
import hashlib
import itertools
import json
import math
import shutil
import subprocess
import tarfile
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Dict

SOURCE = "llm_reasoner/reasoning_scheduler.py"
ALLOWED_HEADS = {"85f22d42aa842e1ad49663cee49cabe4d57d3b21",
                 "6d5c59cc5e18dc0a75aadf2ad135f8d7d3335b0a"}
HISTORY = [
    ("weight_reference", "rev_2c6154f67134", 42, 18, "cb908a7539ca245428df2d6d81a3587d72848cc043ea084664a6f95f086b8353"),
    ("weight_reference", "rev_7e3901e6c11f", 43, 18, "bbd52b661701955dcba3378a5e6f491ed0d862b0769a4c07ae23f50d4fbdc0e9"),
    ("weight_reference", "rev_7bc19f5747e6", 44, 18, "bbcd85e95f956948833ee6e5de8b2e9a50a113da4534cc62dbf908daccda4bc0"),
    ("coverage_scaling", "rev_d3f9392da13e", 42, 18, "1a7118e0ddf30ef8e02a7e964d22e96ae5fbeee9641a9ad1c5b30602d6d9ac8f"),
    ("coverage_scaling", "rev_918e9b859a6a", 42, 54, "1aac0aa189c065eefb0c4c593e963a62c7b8d0bfcdca2f7d7bd0f519ecb4b46c"),
    ("coverage_scaling", "rev_5fbd2de2387d", 42, 108, "0a1fea4790c97eaaf9e7d3e57765e48e7ca9e564d285c2ebbd7978e8ba40c15b"),
    ("coverage_scaling", "rev_76d6a1aa00d8", 42, 198, "c614e8b3007a373442a17ca092bc3704151eba07f1f6f162dddc26632e4ba882"),
    ("coverage_scaling", "rev_1ddf64513b94", 43, 18, "de92809af8a9276c98803e1de66ee860faa4212a99d2018c5a2e5720969eb2e4"),
    ("coverage_scaling", "rev_d8e788b8a39e", 43, 54, "794dd7562c6647221a0efe1f4ee44238ac21806ddd5dcac7839121e5ccd9f0ca"),
    ("coverage_scaling", "rev_953912744660", 43, 108, "70d753ed4e03664fc3302f64d6dda207de842b7b6cc52c148be648e1d846a3ff"),
    ("coverage_scaling", "rev_9fcf5fffd85d", 43, 198, "3ccd6258cc4850ad8f4faae2580126372f994d1b213de3634f866e08fb111f7c"),
    ("coverage_scaling", "rev_19006bdcd0dd", 44, 18, "ffe8eae65a119d93d9078bf458c6769f81f15e181311bf647480876dec08c562"),
    ("coverage_scaling", "rev_3941dfb82a56", 44, 54, "bd16d87e4097b2e5f5ccf568b3f476c78adf8634aea8a877297aee065cafcbfa"),
    ("coverage_scaling", "rev_7c68398cab3f", 44, 108, "727f2ccc3465be7a919dfe78c0c873960aff0fe92c557b1085273977d56ee3da"),
    ("coverage_scaling", "rev_e185e5740561", 44, 198, "189755c5199605759b6c98c447516218d537a4d43115dc7e3ff31f269916a38d"),
]
HIST_HEAD = {"weight_reference": "6cee95b472d9d0c571754b15f806830b731f9504",
             "coverage_scaling": "d640f2441491ca9c5718def73de9560f6bb5c12e"}
NAMES = ("compute_priority_score", "choose_route_with_score",
         "build_reasoning_output_base", "build_bypass_output")
WEIGHTS = (0.0, 0.2, 2.0)
WAITS = (0.0, 1.0, 2.0, 3.0)
CONDITIONS = tuple(itertools.product(WEIGHTS, WAITS))
CONTRASTS = [
    ("weight_0_to_0.2_at_0s", (0.,0.),(.2,0.)),
    ("weight_0.2_to_2_at_0s", (.2,0.),(2.,0.)),
    ("weight_0_to_2_at_0s", (0.,0.),(2.,0.)),
    ("age_0_to_1_at_0.2", (.2,0.),(.2,1.)),
    ("age_0_to_2_at_0.2", (.2,0.),(.2,2.)),
    ("age_0_to_3_at_0.2", (.2,0.),(.2,3.)),
]
FIELDS = ("craving_avg", "stress_avg", "motivation_avg", "self_efficacy_avg")
ROUTES = {"fast_llm", "llm", "rule_based", "drop", "bypass_rule"}


def require(ok, msg):
    if not ok:
        raise RuntimeError(msg)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def git(repo, *args):
    return subprocess.check_output(["git", "-C", str(repo), *args])


def extract(source):
    tree = ast.parse(source)
    chosen = [node for node in tree.body
              if isinstance(node, ast.FunctionDef) and node.name in NAMES]
    require(len(chosen) == len(NAMES) and {n.name for n in chosen} == set(NAMES),
            "Required original scheduler functions not found")
    module = ast.Module(body=chosen, type_ignores=[])
    namespace = {"Dict": Dict, "Any": Any, "time": time,
                 "FORCE_ROUTE": "", "SCHEDULER_VERSION": "T05_offline"}
    exec(compile(module, SOURCE, "exec"), namespace)
    return namespace, {n.name: sha(ast.dump(n, include_attributes=False).encode()) for n in chosen}


def event_result(ns, event, alpha, wait):
    # Reuse actual bypass function. No Kafka or model dispatch.
    if ns["build_bypass_output"](event) is not None:
        return None, "bypass_rule"
    score = ns["compute_priority_score"](event, waiting_sec=wait, evidence_weight=alpha)
    route = ns["choose_route_with_score"](event, score)
    require(math.isfinite(score) and route in ROUTES, "Unexpected score/route")
    return score, route


def boundary_tests(ns):
    tests = []
    def add(case, event, alpha, wait, expected_score, expected_route):
        score, route = event_result(ns, event, alpha, wait)
        require(route == expected_route and (score is None if expected_score is None else
                score is not None and math.isclose(score, expected_score, abs_tol=1e-9)),
                f"Boundary test failed: {case}: {score}, {route}")
        tests.append(dict(case=case, semantic_type=event["semantic_type"],
                          severity=event["severity"], evidence_strength=8,
                          weight=alpha, wait_sec=wait, score=score,
                          preferred_route=route, expected_route=expected_route, passed=True))
    for typ, sev, outcomes in [
        ("ELEVATED_STRESS", "HIGH", [(82,"fast_llm"),(83.6,"fast_llm"),(98,"llm"),(98.6,"llm")]),
        ("ELEVATED_STRESS", "MEDIUM", [(52,"fast_llm"),(53.6,"fast_llm"),(68,"fast_llm"),(68.6,"fast_llm")]),
        ("COMBINED_RELAPSE_RISK", "HIGH", [(105,"llm"),(106.6,"llm"),(121,"llm"),(121.6,"llm")]),
        ("RISING_STRESS_TRAJECTORY", "HIGH", [(88,"rule_based"),(89.6,"rule_based"),(104,"rule_based"),(104.6,"rule_based")]),
        ("ELEVATED_STRESS", "VERY_HIGH", [(112,"llm"),(113.6,"llm"),(128,"llm"),(128.6,"llm")]),
        ("LOW_RECEPTIVITY_CONTEXT", "LOW", [(None,"bypass_rule")]*4),
    ]:
        event = {"semantic_type":typ, "severity":sev, "evidence":{"stress_avg":8}}
        for (a,w),(p,r) in zip([(0.,0.),(.2,0.),(2.,0.),(.2,3.)],outcomes):
            add("controlled_event",event,a,w,p,r)
    event = {"semantic_type":"ELEVATED_STRESS","severity":"HIGH","evidence":{"stress_avg":8}}
    for p,r in [(94.999,"fast_llm"),(95.0,"llm"),(95.001,"llm")]:
        got = ns["choose_route_with_score"](event,p)
        require(got == r, f"Threshold test failed: {p}: {got}")
        tests.append(dict(case="direct_threshold",semantic_type=event["semantic_type"],
                          severity="HIGH",evidence_strength=8,weight=None,wait_sec=None,
                          score=p,preferred_route=got,expected_route=r,passed=True))
    return tests


def csv_out(path, rows):
    require(bool(rows), f"No rows for {path.name}")
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def condition_id(c):
    return f"a{c[0]:g}_t{c[1]:g}".replace(".", "p")


def is_eligible(event, bypass):
    # Scope: HIGH events not covered by unconditional full or deterministic rules.
    return (event["severity"] == "HIGH" and not bypass and
            event["semantic_type"] not in {"COMBINED_RELAPSE_RISK", "RISING_STRESS_TRAJECTORY",
                                         "RISING_CRAVING_TRAJECTORY", "SUSTAINED_ELEVATED_CRAVING"})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path.cwd())
    parser.add_argument("--out", type=Path, default=Path("runs/revision15_t05"))
    parser.add_argument("--self-test-source", type=Path,
                        help="Run boundary checks against a source snapshot only; no formal evidence.")
    args = parser.parse_args()
    if args.self_test_source:
        ns,_ = extract(args.self_test_source.read_bytes())
        print("SELF_TEST_PASS",len(boundary_tests(ns)))
        return
    repo = args.repo.resolve()
    out = args.out if args.out.is_absolute() else repo / args.out
    require(not out.exists(), f"Output exists; refusing overwrite: {out}; choose a fresh --out")
    head = git(repo,"rev-parse","HEAD").decode().strip()
    require(head in ALLOWED_HEADS, f"Unexpected HEAD {head}; expected frozen Stage4 or T01B release")
    require(not git(repo,"diff","HEAD","--"), "Tracked source differences found; freeze clean source first")
    source = (repo/SOURCE).read_bytes()
    require(source == git(repo,"show",f"{head}:{SOURCE}"), "Scheduler working tree differs from HEAD")
    ns, function_hashes = extract(source)
    tests = boundary_tests(ns)
    manifest = dict(scope="OFFLINE_PAIRED_PREFERRED_ROUTE_REPLAY_NOT_NEW_SYSTEM_RUNS",
                    git_head=head, source_path=SOURCE, source_sha256=sha(source),
                    function_ast_sha256=function_hashes, weights=WEIGHTS, waits_sec=WAITS,
                    historical_source_functions={}, report_selection=HISTORY,
                    source_archive_hash_required=True, python=__import__("sys").version,
                    forced_route="", admission_simulated=False)
    for group, commit in HIST_HEAD.items():
        historical = git(repo,"show",f"{commit}:{SOURCE}")
        _, hashes = extract(historical)
        manifest["historical_source_functions"][group] = dict(commit=commit,
            source_sha256=sha(historical), function_ast_sha256=hashes,
            same_score_and_route=all(hashes[k] == function_hashes[k] for k in NAMES[:2]))
    require(all((repo/"runs"/item[1]/"report.json").is_file() for item in HISTORY),
            "Missing selected reports: " + ", ".join(item[1] for item in HISTORY
                         if not (repo/"runs"/item[1]/"report.json").is_file()))
    out.mkdir(parents=True)
    (out/"configuration.json").write_text(json.dumps(manifest,indent=2)+"\n")
    (out/"scheduler_source_snapshot.py").write_bytes(source)
    shutil.copyfile(Path(__file__),out/"T05_SCORE_ROUTE_ONE_SHOT.py")
    csv_out(out/"boundary_tests.csv",tests)
    stats = defaultdict(Counter)
    run_checks = []
    mismatches = []
    example_rows = []
    event_count = 0
    with (out/"paired_events.csv").open("w",newline="",encoding="utf-8") as f:
        writer = None
        for group,run_id,seed,users,expected_sha in HISTORY:
            path = repo/"runs"/run_id/"report.json"
            raw = path.read_bytes()
            require(sha(raw)==expected_sha,
                    f"Archived report SHA mismatch: {run_id}; actual {sha(raw)} expected {expected_sha}")
            report = json.loads(raw)
            require(report["run_id"] == run_id and report["pass"] is True
                    and report["git_head"]==HIST_HEAD[group], f"Report identity/pass mismatch: {run_id}")
            w = report["workload"]
            require(int(w["seed"])==seed and int(w["users"])==users
                    and float(w["evidence_weight"])==.2 and w["policy"]=="hybrid"
                    and w["routing"]=="dynamic" and not w.get("force_route")
                    and w["mode"]=="coverage", f"Report configuration mismatch: {run_id}")
            records = report["records"]
            byid = defaultdict(list)
            for rec in records["audit"]:
                a = rec["value"]
                eid = a.get("semantic_event_id")
                if eid and (a.get("initial_route") is not None or a.get("initial_score") is not None):
                    byid[eid].append((a.get("initial_route"),a.get("initial_score")))
            ids = set()
            c = Counter()
            for rec in records["input"]:
                e = rec["value"]
                eid = e["semantic_event_id"]
                require(eid and eid not in ids, f"Duplicate/missing semantic ID in {run_id}: {eid}")
                ids.add(eid)
                require(e.get("severity") in {"LOW","MEDIUM","HIGH","VERY_HIGH"}
                        and isinstance(e.get("semantic_type"),str) and e["semantic_type"],
                        f"Unexpected event schema: {run_id} {eid}")
                ev = e.get("evidence") or {}
                require(isinstance(ev,dict), f"Invalid evidence: {eid}")
                for k in FIELDS:
                    v=ev.get(k)
                    require(v is None or (not isinstance(v,bool) and math.isfinite(float(v)) and 0<=float(v)<=10),
                            f"Out-of-range evidence {eid} {k}={v}")
                outcomes={cond:event_result(ns,e,*cond) for cond in CONDITIONS}
                ref_score,ref_route=outcomes[(.2,0.)]
                bypass=ref_route=="bypass_rule"
                eligible=is_eligible(e,bypass)
                require(not eligible or all(r in {"llm","fast_llm"} for _,r in outcomes.values()),
                        f"Unexpected route for threshold-eligible event: {eid}")
                c["events"]+=1
                c["bypass"]+=bypass
                c["eligible_high"]+=eligible
                archived=byid.get(eid,[])
                archived_routes={r for r,p in archived if r is not None}
                archived_scores={float(p) for r,p in archived if p is not None}
                route_ok=not archived_routes or archived_routes=={ref_route}
                score_ok=not archived_scores or (ref_score is not None and all(
                    math.isclose(p,ref_score,abs_tol=1e-7) for p in archived_scores))
                c["recorded_initial_route"]+=bool(archived_routes)
                c["recorded_initial_score"]+=bool(archived_scores)
                if not(route_ok and score_ok):
                    c["initial_mismatch"]+=1
                    mismatches.append(dict(run_id=run_id,semantic_event_id=eid,
                        archived_routes=json.dumps(sorted(archived_routes)),
                        archived_scores=json.dumps(sorted(archived_scores)),
                        replay_route=ref_route,replay_score=ref_score))
                row=dict(cohort=group,run_id=run_id,seed=seed,users=users,semantic_event_id=eid,
                         semantic_type=e["semantic_type"],severity=e["severity"],
                         rule_id=e.get("rule_id"),eligible_high=eligible,bypass=bypass,
                         **{k:ev.get(k) for k in FIELDS},
                         archived_initial_routes="|".join(sorted(archived_routes)),
                         archived_initial_scores="|".join(map(str,sorted(archived_scores))),
                         initial_route_matches=route_ok if archived_routes else "",
                         initial_score_matches=score_ok if archived_scores else "")
                for cond,(p,r) in outcomes.items():
                    key=condition_id(cond)
                    row["score_"+key]=p
                    row["route_"+key]=r
                if writer is None:
                    writer=csv.DictWriter(f,fieldnames=list(row))
                    writer.writeheader()
                writer.writerow(row)
                for name,base,alternative in CONTRASTS:
                    old,new=outcomes[base][1],outcomes[alternative][1]
                    for level,identifier in (("run",run_id),("load",str(users)),("cohort","all")):
                        for pop,include in (("all_published",True),("non_bypass",not bypass),
                                             ("eligible_HIGH",eligible),("severity_"+e["severity"],True)):
                            if not include:
                                continue
                            s=stats[(group,level,identifier,pop,name)]
                            s["n"]+=1
                            s["changed"]+=old!=new
                            s["fast_to_full"]+=old=="fast_llm" and new=="llm"
                            s["full_to_fast"]+=old=="llm" and new=="fast_llm"
                            s["other_change"]+=old!=new and (old,new) not in {("fast_llm","llm"),("llm","fast_llm")}
                            s["transition:"+old+"->"+new]+=1
                    if old!=new and len(example_rows)<100:
                        example_rows.append(dict(cohort=group,run_id=run_id,seed=seed,users=users,
                            semantic_event_id=eid,semantic_type=e["semantic_type"],severity=e["severity"],
                            contrast=name,old_score=outcomes[base][0],new_score=outcomes[alternative][0],
                            old_route=old,new_route=new))
            require(c["events"]>0 and c["recorded_initial_route"]>0, f"No input or archived audit matches: {run_id}")
            event_count+=c["events"]
            run_checks.append(dict(cohort=group,run_id=run_id,seed=seed,users=users,
                report_sha256=sha(raw),historical_git_head=report["git_head"],events=c["events"],
                bypass=c["bypass"],eligible_high=c["eligible_high"],
                recorded_initial_route=c["recorded_initial_route"],
                recorded_initial_score=c["recorded_initial_score"],initial_mismatch=c["initial_mismatch"]))
            print("REPLAY",run_id,"events",c["events"],"eligible_HIGH",c["eligible_high"],
                  "initial_mismatch",c["initial_mismatch"],flush=True)
    rows=[]
    for (group,level,identifier,pop,name),s in sorted(stats.items()):
        n=s["n"]
        rows.append(dict(cohort=group,aggregation=level,identifier=identifier,population=pop,
                         contrast=name,n=n,changed=s["changed"],changed_pct=100*s["changed"]/n,
                         fast_to_full=s["fast_to_full"],full_to_fast=s["full_to_fast"],
                         other_change=s["other_change"],
                         transitions=json.dumps({k.removeprefix("transition:"):v for k,v in sorted(s.items())
                                                  if k.startswith("transition:")},sort_keys=True)))
    csv_out(out/"paired_summary.csv",rows)
    csv_out(out/"run_inventory.csv",run_checks)
    if example_rows:
        csv_out(out/"transition_examples.csv",example_rows)
    if mismatches:
        csv_out(out/"archived_initial_mismatches.csv",mismatches)
    headline=[r for r in rows if r["aggregation"]=="cohort" and
              r["population"] in {"all_published","eligible_HIGH"} and
              r["contrast"] in {"weight_0.2_to_2_at_0s","age_0_to_3_at_0.2","weight_0_to_0.2_at_0s"}]
    for r in headline:
        print("RESULT",r["cohort"],r["population"],r["contrast"],
              f'{r["changed"]}/{r["n"]} ({r["changed_pct"]:.3f}%)',flush=True)
    report=dict(status="PASS" if not mismatches else "REVIEW_REQUIRED", source_runs=len(run_checks),
        boundary_tests=len(tests),published_events=event_count,
        counterfactual_conditions=len(CONDITIONS),paired_scores_and_routes=event_count*len(CONDITIONS),
        archived_initial_mismatches=len(mismatches),headlines=headline,
        note="Preferred routes only. No admission, execution, latency, clinical or quality claims. Cohorts not pooled.")
    (out/"summary.json").write_text(json.dumps(report,indent=2)+"\n")
    (out/"README.txt").write_text(
        "T05 offline deterministic sensitivity; existing published event inputs, not new system runs.\n"
        "The three reference-weight evidence runs and 12 coverage-scaling runs are preselected from the archived inventory.\n"
        "For each semantic event, run the exact original score and route functions extracted from the release source.\n"
        "Direct bypass is handled by the original bypass function. FORCE_ROUTE is unset. No broker/model calls.\n"
        "Weights 0, 0.2, 2; controlled waits 0,1,2,3s; all inputs unchanged within each event.\n"
        "All published events, non-bypass events, severity and threshold-eligible HIGH subsets reported separately.\n"
        "Each run-event is one paired observation; no inference of independent patient observations.\n"
        "Transition examples are capped at first 100 and not a representative sample; paired_events.csv is complete.\n"
        "Compare reference initial route/score with retained audit wherever available; mismatch requires review.\n"
        "Historical sources and report checksums are recorded in configuration.json/run_inventory.csv.\n"
        "A condition is a deterministic counterfactual, not a live system trial or proof of dispatch.\n")
    artifacts=sorted(p for p in out.iterdir() if p.is_file())
    (out/"SHA256SUMS").write_text("".join(f"{sha(p.read_bytes())}  {p.name}\n" for p in artifacts))
    package=out/"T05_EVIDENCE.tar.gz"
    with tarfile.open(package,"w:gz") as t:
        for p in sorted(out.iterdir()):
            if p!=package and p.is_file():
                t.add(p,arcname=p.name)
    print("T05_"+report["status"],"source_runs",len(run_checks),"events",event_count,
          "boundary_tests",len(tests),"mismatches",len(mismatches))
    print("EVIDENCE",package, "SHA256",sha(package.read_bytes()))
    if mismatches:
        raise SystemExit(2)

if __name__=="__main__":
    main()
