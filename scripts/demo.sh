#!/usr/bin/env bash
# End-to-end demo of the slow-log query API.
# Usage: ./scripts/demo.sh [base_url]
set -euo pipefail

BASE="${1:-http://localhost:8000}"
FROM="$(date -d '4 days ago' +%F 2>/dev/null || date -v-4d +%F)"
TO="$(date +%F)"

say() { printf '\n\033[1m== %s ==\033[0m\n' "$*"; }

say "health"
curl -s "$BASE/healthz"; echo

say "quota before any job"
curl -s "$BASE/quota"; echo

say "1) normal job: 5 days, 400MB spill budget (sort spills ~250MB, then succeeds)"
JOB_OK=$(curl -s -X POST "$BASE/jobs" -H 'content-type: application/json' -d "{
  \"date_from\": \"$FROM\", \"date_to\": \"$TO\",
  \"max_spill\": \"400MB\", \"limit\": 20}" | python3 -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
echo "job_id=$JOB_OK"
until s=$(curl -s "$BASE/jobs/$JOB_OK" | python3 -c 'import sys,json;d=json.load(sys.stdin);print(d["status"])' ); \
      [ "$s" = succeeded ] || [ "$s" = failed ] || [ "$s" = cancelled ]; do
  printf '  status=%s\n' "$s"; sleep 2
done
echo "final status: $s"
say "top-5 slowest rows of job $JOB_OK"
curl -s "$BASE/jobs/$JOB_OK/result" | python3 -c '
import sys, json
d = json.load(sys.stdin)
print("row_count:", d["row_count"])
for r in d["rows"][:5]:
    print("  {}  {:>7}ms  {} {}".format(r["ts"], r["latency_ms"], r["method"], r["path"]))'

say "2) job asking for more than the 512MB total quota -> rejected 422"
curl -s -o /dev/null -w 'http_status=%{http_code}\n' -X POST "$BASE/jobs" \
  -H 'content-type: application/json' \
  -d "{\"date_from\": \"$FROM\", \"date_to\": \"$TO\", \"max_spill\": \"600MB\"}"

say "3) two 400MB jobs against a 512MB pool -> second waits for the first"
J1=$(curl -s -X POST "$BASE/jobs" -H 'content-type: application/json' -d "{
  \"date_from\": \"$FROM\", \"date_to\": \"$TO\",
  \"max_spill\": \"400MB\", \"limit\": 10}" | python3 -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
J2=$(curl -s -X POST "$BASE/jobs" -H 'content-type: application/json' -d "{
  \"date_from\": \"$FROM\", \"date_to\": \"$TO\",
  \"max_spill\": \"400MB\", \"limit\": 10}" | python3 -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
echo "job1=$J1 job2=$J2"
for i in 1 2 3 4 5 6 7 8; do
  s1=$(curl -s "$BASE/jobs/$J1" | python3 -c 'import sys,json;print(json.load(sys.stdin)["status"])')
  s2=$(curl -s "$BASE/jobs/$J2" | python3 -c 'import sys,json;print(json.load(sys.stdin)["status"])')
  echo "  poll#$i  job1=$s1  job2=$s2"
  if [ "$s1" = running ] && [ "$s2" = queued ]; then
    echo "quota while job1 holds 400MB (job2 is queued):"
    curl -s "$BASE/quota"; echo
    break
  fi
  sleep 0.15
done
echo "cancelling the queued job2..."
curl -s -X POST "$BASE/jobs/$J2/cancel" | python3 -m json.tool | grep -E '"(status|message)"'
echo "job2 result must be unavailable:"
curl -s -o /dev/null -w 'http_status=%{http_code}\n' "$BASE/jobs/$J2/result"
echo "waiting for job1 to finish..."
until s=$(curl -s "$BASE/jobs/$J1" | python3 -c 'import sys,json;print(json.load(sys.stdin)["status"])'); \
      [ "$s" = succeeded ] || [ "$s" = failed ]; do sleep 1; done
echo "job1 final: $s"

say "4) tiny 8MB spill budget over 5 days -> DuckDB reports spill limit exceeded"
JOB_TINY=$(curl -s -X POST "$BASE/jobs" -H 'content-type: application/json' -d "{
  \"date_from\": \"$FROM\", \"date_to\": \"$TO\",
  \"max_spill\": \"8MB\", \"limit\": 10}" | python3 -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
until s=$(curl -s "$BASE/jobs/$JOB_TINY" | python3 -c 'import sys,json;print(json.load(sys.stdin)["status"])'); \
      [ "$s" = succeeded ] || [ "$s" = failed ]; do sleep 1; done
echo "final status: $s (expect failed)"
curl -s "$BASE/jobs/$JOB_TINY" | python3 -c 'import sys,json;print("error:",json.load(sys.stdin)["error"][:160])'
echo "failed job result must be unavailable:"
curl -s -o /dev/null -w 'http_status=%{http_code}\n' "$BASE/jobs/$JOB_TINY/result"

say "quota after everything (expect full pool back)"
curl -s "$BASE/quota"; echo
