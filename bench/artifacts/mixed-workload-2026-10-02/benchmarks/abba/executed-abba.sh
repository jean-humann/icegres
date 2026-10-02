#!/usr/bin/env bash
# Prepared only. Run after the final binaries are frozen and the host is quiet.
set -euo pipefail
if [[ $# != 3 ]]; then
  echo "usage: $0 BASELINE_BINARY CANDIDATE_BINARY NEW_OUTPUT_DIRECTORY" >&2
  exit 2
fi
BASELINE=$1
CANDIDATE=$2
OUTPUT=$3
PYTHON=/tmp/icegres-review-venv-01a0fc62/bin/python
BENCH=/tmp/icegres-mixed-gate-01a0fc62/bench
[[ -x "$BASELINE" && -x "$CANDIDATE" && -x "$PYTHON" ]] || exit 2
[[ ! -e "$OUTPUT" ]] || { echo "output directory already exists" >&2; exit 2; }
mkdir -p "$OUTPUT"
"$PYTHON" - "$BASELINE" "$CANDIDATE" "$BENCH" "$OUTPUT" <<'PYMETA'
import hashlib, json, pathlib, platform, subprocess, sys, time
baseline, candidate, bench, output = map(pathlib.Path, sys.argv[1:])
def digest(path):
    with path.open('rb') as stream: return hashlib.file_digest(stream, 'sha256').hexdigest()
result = {'prepared_at_unix_seconds': time.time(), 'platform': platform.platform(),
          'order': ['baseline-1', 'candidate-1', 'candidate-2', 'baseline-2'],
          'rows': 20000, 'files': 10, 'transactions': 300, 'memory_mb_per_process': 1024,
          'whole_run_timeout_seconds': 300,
          'runner_sha256': {name: digest(bench/name) for name in ['mixed_workload.py', 'run_status.py', 'check_metrics.py']}}
for label, binary in [('baseline', baseline), ('candidate', candidate)]:
    result[label] = {'path': str(binary.resolve()), 'sha256': digest(binary),
                     'version': subprocess.check_output([str(binary.resolve()), '--version'], text=True).strip()}
    manifest = binary.parent/'manifest.json'
    if manifest.exists(): result[label]['build_manifest'] = json.loads(manifest.read_text())
(output/'comparison-manifest.json').write_text(json.dumps(result, indent=2)+'\n')
PYMETA
run_one() {
  local label=$1
  local binary=$2
  "$PYTHON" "$BENCH/mixed_workload.py" \
    --binary "$binary" --label "$label" \
    --output "$OUTPUT/$label.json" --logs "$OUTPUT/$label.logs" \
    --rows 20000 --files 10 --samples 300 --memory-mb 1024 --timeout 300 \
    --catalog-uri http://127.0.0.1:8181/catalog --warehouse lakehouse \
    --s3-endpoint http://127.0.0.1:9000 \
    > "$OUTPUT/$label.run.log" 2>&1
}
run_one baseline-1 "$BASELINE"
run_one candidate-1 "$CANDIDATE"
run_one candidate-2 "$CANDIDATE"
run_one baseline-2 "$BASELINE"
# Keep both pair verdicts; a passing pair must not overwrite a failing pair.
failures=0
"$PYTHON" "$BENCH/check_metrics.py" --mixed \
  "$OUTPUT/baseline-1.json" "$OUTPUT/candidate-1.json" \
  > "$OUTPUT/pair-1.gate.log" 2>&1 || failures=$((failures+1))
"$PYTHON" "$BENCH/check_metrics.py" --mixed \
  "$OUTPUT/baseline-2.json" "$OUTPUT/candidate-2.json" \
  > "$OUTPUT/pair-2.gate.log" 2>&1 || failures=$((failures+1))
exit "$failures"
