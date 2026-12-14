#!/usr/bin/env bash
# Run a command and record evidence under evidence/runs/<run_id>/:
#   command.txt (sanitized), output.log, exit_code, run.json (timing/host)
# Usage: scripts/run_logged.sh <run_label> <command...>
# The run id is <UTC timestamp>_<label>. Secrets are masked from the recorded command and log.
set -uo pipefail
label="${1:?run label}"; shift
cd "$(dirname "$0")/.."
run_id="$(date -u +%Y%m%dT%H%M%SZ)_${label}"
dir="evidence/runs/${run_id}"
mkdir -p -m 2775 "$dir"
if [ "$(uname -s)" = "Darwin" ]; then SED_LB="-l"; else SED_LB="-u"; fi   # line-buffered for live logs
mask() { sed $SED_LB -E 's/(PASSWORD|password|TOKEN|token|SECRET|secret)([=: ]+)[^ ]+/\1\2***REDACTED***/g'; }
printf '%q ' "$@" | mask > "$dir/command.txt"; echo >> "$dir/command.txt"
start_s=$(date -u +%s); start_iso=$(date -u +%Y-%m-%dT%H:%M:%SZ)
echo "[run_logged] run_id=$run_id"
export CITIBIKE_RUN_ID="$run_id"
"$@" 2>&1 | mask | tee "$dir/output.log"
rc=${PIPESTATUS[0]}
end_s=$(date -u +%s); end_iso=$(date -u +%Y-%m-%dT%H:%M:%SZ)
echo "$rc" > "$dir/exit_code"
cat > "$dir/run.json" <<EOF
{"run_id": "$run_id", "label": "$label", "started_at_utc": "$start_iso", "finished_at_utc": "$end_iso",
 "wall_seconds": $((end_s-start_s)), "exit_code": $rc, "host": "$(hostname -s)",
 "working_directory": "$(pwd)", "command_file": "command.txt", "log_file": "output.log"}
EOF
echo "[run_logged] exit_code=$rc wall_seconds=$((end_s-start_s)) evidence=$dir"
exit "$rc"
