#!/usr/bin/env bash
# Sequential, isolated, post-Revision-05 validation. No production service restart.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
ROOT="$PWD"
source "$HOME/kafka-cep-prototype/.venv/bin/activate"
if [[ -n "$(git status --porcelain)" ]]; then
  echo 'Commit the guard patch before collecting live evidence.' >&2
  exit 1
fi
if pgrep -af '[p]ython[^ ]* .*experiments/revision_(integrated_run|evaluation_matrix|guard_evaluation|decision_quality)\.py'; then
  echo 'Another evaluation appears to be running. Do not mix resource measurements.' >&2
  exit 1
fi
archive="$HOME/Downloads/REVISION_05_QUALITY_RESULT.tar.gz"
work="runs/revision05b_$(date -u +%Y%m%dT%H%M%SZ)_$$"
mkdir -p "$work" "$HOME/Downloads"
sha256sum "$archive" > "$work/input_archive.sha256"
git rev-parse HEAD > "$work/git_head.txt"
nvidia-smi > "$work/nvidia_preflight.txt"
python3 -u experiments/test_revision_semantic_guard.py --archive "$archive" 2>&1 | tee "$work/offline_regression.log"
python3 -u experiments/revision_guard_evaluation.py --archive "$archive" --out "$work/quality" --execute 2>&1 | tee "$work/quality.log"
{
  docker exec kafka-cep-prototype-ollama_full-1 ollama ps
  docker exec kafka-cep-prototype-ollama_fast-1 ollama ps
  nvidia-smi
} > "$work/model_residency.txt"
# Same logical workload and policy as frozen Revision 04 scaling at 18/108 users.
# Retain unfavorable quality/performance outcomes; do not gate on improved metrics.
python3 -u experiments/revision_evaluation_matrix.py --execute --suite scaling \
  --mode coverage --loads 18 108 --seeds 42 43 44 --steps 24 --interval 5 --jitter 0.5 \
  --publication-policy all_matched_windows --warmup 1 --timeout 300 \
  --bootstrap localhost:9092 --ksql-url http://localhost:8088 2>&1 | tee "$work/matrix.log"
matrix_report=$(awk '/^MATRIX_REPORT /{p=$2} END{print p}' "$work/matrix.log")
if [[ ! "$matrix_report" =~ ^"$ROOT"/runs/matrix_[a-f0-9]+/matrix\.json$ || ! -f "$matrix_report" ]]; then
  echo 'Missing matrix report; retained run data on server.' >&2
  exit 1
fi
python3 - "$matrix_report" <<'PY'
import json,sys
from pathlib import Path
r=json.loads(Path(sys.argv[1]).read_text())
if not r['pass'] or len(r['runs']) != 6 or not all(x['pass'] for x in r['runs']):
    raise SystemExit('Incomplete live validation matrix')
PY
{ printf '%s\n' "$work"; cat "$(dirname "$matrix_report")/archive_paths.txt"; } > "$work/archive_paths.txt"
output="$HOME/Downloads/REVISION_05B_GUARD_RESULT.tar.gz"
if [[ -e "$output" ]]; then
  output="$HOME/Downloads/REVISION_05B_GUARD_RESULT_$(date -u +%Y%m%dT%H%M%SZ)_$$.tar.gz"
fi
tar -czf "$output" -T "$work/archive_paths.txt"
sha256sum "$output"
echo "REVISION_05B_VALIDATION_COMPLETE $output"
