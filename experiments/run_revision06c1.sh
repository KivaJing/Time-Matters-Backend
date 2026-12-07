#!/usr/bin/env bash
# Three trajectory arms, three paired behaviour seeds. Fresh isolated topics.
# Retain partial/failed evidence. No legacy Compose service changes.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
ROOT="$PWD"
source "$HOME/kafka-cep-prototype/.venv/bin/activate"
if [[ -n "$(git status --porcelain)" ]]; then
  echo 'Commit the 06C1 patch before collecting live evidence.' >&2
  exit 1
fi
if pgrep -af '[p]ython[^ ]* .*experiments/revision_(integrated_run|evaluation_matrix|guard_evaluation|decision_quality|trajectory_replay)\.py'; then
  echo 'Another evaluation appears to be running.' >&2
  exit 1
fi
work="runs/revision06c1_$(date -u +%Y%m%dT%H%M%SZ)_$$"
mkdir -p "$work" "$HOME/Downloads"
printf '%s\n' "$work" > "$work/archive_paths.txt"
git rev-parse HEAD > "$work/git_head.txt"
rc=0
sha256sum -c runs/revision_freeze/REVISION_06B_ARCHIVES.sha256 > "$work/frozen_archive_check.txt" 2>&1 || rc=$?
if [[ "$rc" == 0 ]]; then nvidia-smi > "$work/nvidia_preflight.txt" 2>&1 || rc=$?; fi
if [[ "$rc" == 0 ]]; then
  for name in kafka-cep-prototype-ollama_full-1 kafka-cep-prototype-ollama_fast-1; do
    docker inspect "$name" --format '{{.Name}} {{.Image}} {{.State.Running}}'
  done > "$work/ollama_images.txt" 2>&1 || rc=$?
fi
if [[ "$rc" == 0 ]]; then
  for test in experiments/test_revision*.py; do
    python3 -u "$test" >> "$work/tests.log" 2>&1 || { rc=$?;break; }
  done
fi
if [[ "$rc" == 0 ]]; then
  python3 -u experiments/revision_trajectory_replay.py \
    --archive "$HOME/Downloads/REVISION_06B_WORKLOAD_RESULT.tar.gz" \
    --out "$work/offline_replay.json" 2>&1 | tee "$work/offline.log" || rc=$?
fi
if [[ "$rc" == 0 ]]; then
  python3 -u experiments/revision_evaluation_matrix.py --execute --suite trajectory \
    --mode sustained_risk --loads 18 --seeds 42 43 44 --schedule-seed 2026 --steps 48 --interval 10 --jitter 0.5 \
    --publication-policy all_matched_windows --warmup 1 --timeout 300 \
    --bootstrap localhost:9092 --ksql-url http://localhost:8088 2>&1 | tee "$work/matrix.log" || rc=$?
fi
if [[ -f "$work/matrix.log" ]]; then
  matrix_report=$(awk '/^MATRIX_REPORT /{p=$2} END{print p}' "$work/matrix.log")
  if [[ "$matrix_report" =~ ^"$ROOT"/runs/matrix_[a-f0-9]+/matrix\.json$ && -f "$matrix_report" ]]; then
    cat "$(dirname "$matrix_report")/archive_paths.txt" >> "$work/archive_paths.txt"
    if [[ "$rc" == 0 ]]; then
      python3 - "$matrix_report" <<'PY' || rc=$?
import json,sys
from pathlib import Path
r=json.loads(Path(sys.argv[1]).read_text())
if not r['pass'] or r['suite']!='trajectory' or len(r['runs'])!=9 or len(r['matched_signatures'])!=3 or not all(x['pass'] and x['trajectory_audit']['pass_'] for x in r['runs']):
    raise SystemExit('Incomplete trajectory comparison')
PY
    fi
  else
    rc=1
  fi
elif [[ "$rc" == 0 ]]; then rc=1; fi
printf '%s\n' "$rc" > "$work/exit_code.txt"
output="$HOME/Downloads/REVISION_06C1_TRAJECTORY_RESULT.tar.gz"
if [[ "$rc" != 0 ]]; then output="$HOME/Downloads/REVISION_06C1_TRAJECTORY_FAILED_$(date -u +%Y%m%dT%H%M%SZ)_$$.tar.gz"; fi
if [[ -e "$output" ]]; then output="${output%.tar.gz}_$(date -u +%Y%m%dT%H%M%SZ)_$$.tar.gz"; fi
tar -czf "$output" -T "$work/archive_paths.txt"
sha256sum "$output"
if [[ "$rc" == 0 ]]; then echo "REVISION_06C1_VALIDATION_COMPLETE $output"; else echo "REVISION_06C1_VALIDATION_FAILED $output" >&2; fi
exit "$rc"
