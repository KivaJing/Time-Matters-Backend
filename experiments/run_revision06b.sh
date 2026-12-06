#!/usr/bin/env bash
# Four simulator/precision arms, three behavior seeds, sequential isolated live runs.
# Retain failures; no modification to legacy Compose services, topics or volumes.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
ROOT="$PWD"
source "$HOME/kafka-cep-prototype/.venv/bin/activate"
if [[ -n "$(git status --porcelain)" ]]; then
  echo 'Commit the 06B patch before collecting live evidence.' >&2
  exit 1
fi
if pgrep -af '[p]ython[^ ]* .*experiments/revision_(integrated_run|evaluation_matrix|guard_evaluation|decision_quality)\.py'; then
  echo 'Another evaluation appears to be running.' >&2
  exit 1
fi
work="runs/revision06b_$(date -u +%Y%m%dT%H%M%SZ)_$$"
mkdir -p "$work" "$HOME/Downloads"
git rev-parse HEAD > "$work/git_head.txt"
nvidia-smi > "$work/nvidia_preflight.txt"
for name in kafka-cep-prototype-ollama_full-1 kafka-cep-prototype-ollama_fast-1; do
  docker inspect "$name" --format '{{.Name}} {{.Image}} {{.State.Running}}'
done > "$work/ollama_images.txt"
python3 -u experiments/test_revision_workload.py 2>&1 | tee "$work/tests.log"
rc=0
python3 -u experiments/revision_evaluation_matrix.py --execute --suite workload \
  --loads 18 --seeds 42 43 44 --schedule-seed 2026 --steps 48 --interval 10 --jitter 0.5 \
  --publication-policy all_matched_windows --warmup 1 --timeout 300 \
  --bootstrap localhost:9092 --ksql-url http://localhost:8088 2>&1 | tee "$work/matrix.log" || rc=$?
printf '%s\n' "$rc" > "$work/matrix_exit_code.txt"
matrix_report=$(awk '/^MATRIX_REPORT /{p=$2} END{print p}' "$work/matrix.log")
printf '%s\n' "$work" > "$work/archive_paths.txt"
if [[ "$matrix_report" =~ ^"$ROOT"/runs/matrix_[a-f0-9]+/matrix\.json$ && -f "$matrix_report" ]]; then
  cat "$(dirname "$matrix_report")/archive_paths.txt" >> "$work/archive_paths.txt"
  if [[ "$rc" == 0 ]]; then
    python3 - "$matrix_report" <<'PY' || rc=$?
import json,sys
from pathlib import Path
r=json.loads(Path(sys.argv[1]).read_text())
if not r['pass'] or len(r['runs'])!=12 or not all(x['pass'] for x in r['runs']) or len(r['precision_pairs'])!=6 or not all(x['pass_'] for x in r['precision_pairs'].values()):
    raise SystemExit('Incomplete live workload comparison')
PY
  fi
else
  rc=1
fi
printf '%s\n' "$rc" > "$work/matrix_exit_code.txt"
output="$HOME/Downloads/REVISION_06B_WORKLOAD_RESULT.tar.gz"
if [[ "$rc" != 0 ]]; then output="$HOME/Downloads/REVISION_06B_WORKLOAD_FAILED_$(date -u +%Y%m%dT%H%M%SZ)_$$.tar.gz"; fi
if [[ -e "$output" ]]; then output="${output%.tar.gz}_$(date -u +%Y%m%dT%H%M%SZ)_$$.tar.gz"; fi
tar -czf "$output" -T "$work/archive_paths.txt"
sha256sum "$output"
if [[ "$rc" == 0 ]]; then echo "REVISION_06B_VALIDATION_COMPLETE $output"; else echo "REVISION_06B_VALIDATION_FAILED $output" >&2; fi
exit "$rc"
