#!/usr/bin/env bash
# Parameter screening, simulated source/CEP preflight, then isolated live runs.
# Retain partial evidence on failure. Never stop or reconfigure legacy services.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
ROOT="$PWD"
source "$HOME/kafka-cep-prototype/.venv/bin/activate"
mode="${1:-pilot}"
case "$mode" in
  pilot) expected=6; seeds=(42); users=3; steps=12; profiles=(--profiles ordered_h0 window15_h0 advance10_h0 min3_h0 delta1_5_h0 moderate_h0); result=PILOT ;;
  full) expected=24; seeds=(42 43 44); users=18; steps=48; profiles=(); result=PARAMETER ;;
  *) echo "Usage: $0 [pilot|full]" >&2; exit 2 ;;
esac
if [[ -n "$(git status --porcelain)" ]]; then echo 'Commit the 06C3 patch before collecting live evidence.' >&2; exit 1; fi
if pgrep -af '[p]ython[^ ]* .*experiments/revision_(integrated_run|evaluation_matrix|guard_evaluation|decision_quality|trajectory_replay|disorder_probe|disorder_preflight|parameter_screen|parameter_preflight)\.py'; then
  echo 'Another evaluation appears to be running.' >&2; exit 1
fi
work="runs/revision06c3_${mode}_$(date -u +%Y%m%dT%H%M%SZ)_$$"
mkdir -p "$work" "$HOME/Downloads"
printf '%s\n' "$work" > "$work/archive_paths.txt"
git rev-parse HEAD > "$work/git_head.txt"
printf '%s\n' "$mode" > "$work/mode.txt"
rc=0
sha256sum -c runs/revision_freeze/REVISION_06C2_ARCHIVES.sha256 > "$work/frozen_archive_check.txt" 2>&1 || rc=$?
# Full study is gated on a successful, checksum-verified pilot of identical code.
if [[ "$rc" == 0 && "$mode" == full ]]; then
  sha256sum -c runs/revision_freeze/REVISION_06C3_PILOT.sha256 >> "$work/frozen_archive_check.txt" 2>&1 || rc=$?
  if [[ "$rc" == 0 ]]; then
    python3 - "$HOME/Downloads/REVISION_06C3_PILOT_RESULT.tar.gz" "$(git rev-parse HEAD)" <<'PY' > "$work/pilot_check.txt" 2>&1 || rc=$?
import json,sys,tarfile
with tarfile.open(sys.argv[1],'r|gz') as t:
    found={}
    for m in t:
        if m.isfile() and m.name.startswith('runs/revision06c3_pilot_') and m.name.rsplit('/',1)[-1] in ('git_head.txt','exit_code.txt'):
            k=m.name.rsplit('/',1)[-1];assert k not in found;found[k]=t.extractfile(m).read().decode().strip()
        if m.isfile() and m.name.startswith('runs/matrix_') and m.name.endswith('/matrix.json'):
            assert 'matrix' not in found;found['matrix']=json.load(t.extractfile(m))
    assert found['git_head.txt']==sys.argv[2] and found['exit_code.txt']=='0'
    m=found['matrix'];assert m['suite']=='parameters' and m['pass'] and len(m['runs'])==6 and all(r['pass'] for r in m['runs'])
    assert {r['profile'] for r in m['runs']}=={'ordered_h0','window15_h0','advance10_h0','min3_h0','delta1_5_h0','moderate_h0'}
print('REVISION_06C3_IDENTICAL_CODE_PILOT_PASS')
PY
  fi
fi
if [[ "$rc" == 0 ]]; then nvidia-smi > "$work/nvidia_preflight.txt" 2>&1 || rc=$?; fi
if [[ "$rc" == 0 ]]; then
  for name in kafka-cep-prototype-ollama_full-1 kafka-cep-prototype-ollama_fast-1; do
    docker inspect "$name" --format '{{.Name}} {{.Image}} {{.State.Running}}'
  done > "$work/ollama_images.txt" 2>&1 || rc=$?
fi
if [[ "$rc" == 0 ]]; then
  for test in experiments/test_revision*.py; do
    python3 -u "$test" >> "$work/tests.log" 2>&1 || { rc=$?; break; }
  done
fi
if [[ "$rc" == 0 ]]; then
  python3 -u experiments/revision_parameter_screen.py --archive "$HOME/Downloads/REVISION_06C2_DISORDER_RESULT.tar.gz" --out "$work/offline_screen" 2>&1 | tee "$work/screen.log" || rc=$?
fi
if [[ "$rc" == 0 ]]; then
  python3 -u experiments/revision_parameter_preflight.py --archive "$HOME/Downloads/REVISION_06C2_DISORDER_RESULT.tar.gz" --out "$work/preflight.json" 2>&1 | tee "$work/preflight.log" || rc=$?
fi
if [[ "$rc" == 0 ]]; then
  python3 -u experiments/revision_evaluation_matrix.py --execute --suite parameters \
    --mode sustained_risk --loads "$users" --seeds "${seeds[@]}" --schedule-seed 2026 --steps "$steps" --interval 10 --jitter 0.5 \
    --publication-policy all_matched_windows --warmup 1 --timeout 300 --bootstrap localhost:9092 --ksql-url http://localhost:8088 \
    "${profiles[@]}" 2>&1 | tee "$work/matrix.log" || rc=$?
fi
if [[ -f "$work/matrix.log" ]]; then
  matrix_report=$(awk '/^MATRIX_REPORT /{p=$2} END{print p}' "$work/matrix.log")
  if [[ "$matrix_report" =~ ^"$ROOT"/runs/matrix_[a-f0-9]+/matrix\.json$ && -f "$matrix_report" ]]; then
    cat "$(dirname "$matrix_report")/archive_paths.txt" >> "$work/archive_paths.txt"
    if [[ "$rc" == 0 ]]; then
      python3 - "$matrix_report" "$expected" "${#seeds[@]}" "$work" <<'PY' || rc=$?
import json,sys
from pathlib import Path
r=json.loads(Path(sys.argv[1]).read_text());expected=int(sys.argv[2]);seeds=int(sys.argv[3]);work=Path(sys.argv[4])
s=json.loads((work/'offline_screen/screen.json').read_text());p=json.loads((work/'preflight.json').read_text())
if not (s['pass_'] and len(s['runs'])==57 and p['pass_'] and len(p['runs'])==24 and s['archive_sha256']==p['archive_sha256'] and r['pass'] and r['suite']=='parameters' and len(r['runs'])==expected and len(r['matched_signatures'])==seeds and len(r['matched_parameter_signatures'])==5*seeds and len(r['matched_delivery_signatures'])==2*seeds and all(x['pass'] and x['disorder_audit']['pass_'] and x['trajectory_audit']['pass_'] and 'parameter_recheck' in x for x in r['runs'])):
    raise SystemExit('Incomplete parameter validation')
PY
    fi
  else rc=1; fi
elif [[ "$rc" == 0 ]]; then rc=1; fi
printf '%s\n' "$rc" > "$work/exit_code.txt"
output="$HOME/Downloads/REVISION_06C3_${result}_RESULT.tar.gz"
if [[ "$rc" != 0 ]]; then output="$HOME/Downloads/REVISION_06C3_${result}_FAILED_$(date -u +%Y%m%dT%H%M%SZ)_$$.tar.gz"; fi
if [[ -e "$output" ]]; then output="${output%.tar.gz}_$(date -u +%Y%m%dT%H%M%SZ)_$$.tar.gz"; fi
tar -czf "$output" -T "$work/archive_paths.txt"
sha256sum "$output"
if [[ "$rc" == 0 ]]; then echo "REVISION_06C3_${result}_VALIDATION_COMPLETE $output"; else echo "REVISION_06C3_${result}_VALIDATION_FAILED $output" >&2; fi
exit "$rc"
