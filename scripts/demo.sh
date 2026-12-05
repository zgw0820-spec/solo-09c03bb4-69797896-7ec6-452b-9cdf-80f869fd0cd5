#!/usr/bin/env bash
# End-to-end demo of the slow-log query API (two-phase narrow sort).
# Usage: ./scripts/demo.sh [base_url]
#
# Scenarios:
#   1. normal 5-day export (400MB spill budget, limit 20) -> the deterministic
#      tie-break / duplicate-request-id anchor rows come back in exact order;
#   2. max_spill above the 512MB total pool -> 422;
#   3. two 400MB jobs on a 512MB pool -> second queues, cancel it;
#   4. HEADLINE: the original 8MB per-job quota over 5 days. The legacy wide
#      sort overflowed this exact budget; the two-phase query completes under
#      the same 128MB memory limit and 8MB spill cap;
#   5. (Docker only) scripts/bench_compare.py prints the legacy-vs-new
#      measurement under the same config;
#   6. (Docker only) scripts/swap_check.py performs the atomic file-replace
#      scenario and verifies the job fails with "file replaced" and 409.
set -euo pipefail

BASE="${1:-http://localhost:8000}"
# The shipped sample dataset is pinned to these dates by docker-compose;
# override with FROM/TO env vars when using a freshly generated range.
FROM="${FROM:-2026-12-01}"
TO="${TO:-2026-12-05}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

say() { printf '\n\033[1m== %s ==\033[0m\n' "$*"; }

json_field() { python3 -c 'import sys,json; print(json.load(sys.stdin)[sys.argv[1]])' "$1"; }

post_job() {
  local body="$1"
  curl -s -X POST "$BASE/jobs" -H 'content-type: application/json' -d "$body"
}

wait_status() {
  local job_id="$1" status=""
  local deadline=$(( $(date +%s) + 600 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    status="$(curl -s "$BASE/jobs/$job_id" | json_field status)"
    case "$status" in
      succeeded|failed|cancelled) printf '%s' "$status"; return 0 ;;
    esac
    sleep 0.5
  done
  printf 'timeout'
}

show_top() {
  local job_id="$1" n="${2:-8}"
  local rf="/tmp/demo-top-check.json"
  curl -s "$BASE/jobs/$job_id/result" > "$rf"
  python3 - "$rf" "$n" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
n = int(sys.argv[2])
print("row_count:", d["row_count"])
for i, r in enumerate(d["rows"][:n], 1):
    p = r.get("path") or ""
    rid = r["request_id"][:24]
    ts = r["ts"][:19]
    lat = r["latency_ms"]
    print(f"  {i:2d}. lat={lat:>8}ms  {ts}  rid={rid:24} "
          f"path_len={len(p):4d}  {p[:72]}")
PY
  rm -f "$rf"
}

check_tie_order() {
  local job_id="$1"
  local rf="/tmp/demo-result-check.json"
  curl -s "$BASE/jobs/$job_id/result" > "$rf"
  python3 - "$job_id" "$rf" <<'PY'
import json, sys
jid, rf = sys.argv[1], sys.argv[2]
d = json.load(open(rf))
rows = d["rows"]
assert d["row_count"] == len(rows) == 20, (d["row_count"], len(rows))
top5 = rows[:5]
assert all(r["request_id"] == "dup-tie-crossfile" for r in top5), \
    [r["request_id"] for r in top5]
markers = [r["path"] for r in top5]
days = ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04", "2026-12-05"]
for day, path in zip(days, markers):
    assert f"crossfile/{day}/" in path, (day, path[:80])
# same-file tie pair (alpha before beta) follows the five cross-file anchors
b = rows[5:7]
assert "samefile/2026-12-01/alpha-row-first" in b[0]["path"], b[0]["path"][:80]
assert "samefile/2026-12-01/beta-row-second" in b[1]["path"], b[1]["path"][:80]
# the duplicated request id appears once per physical row with distinct paths
dups = [r for r in rows if r["request_id"] == "dup-tie-crossfile"]
assert len({r["path"] for r in dups}) == 5, "duplicate request_id rows must each carry their own path"
print(f"tie-order check PASS: 5 cross-file duplicates ordered by path, "
      f"same-file alpha<beta, all duplicate rows have distinct details (job {jid})")
PY
  rm -f "$rf"
}

say "health"
curl -s "$BASE/healthz"; echo

say "quota before any job"
curl -s "$BASE/quota"; echo

say "1) normal job: $FROM..$TO, 400MB spill budget, limit 20 (two-phase)"
JOB_OK_JSON="$(post_job "{
  \"date_from\": \"$FROM\", \"date_to\": \"$TO\",
  \"max_spill\": \"400MB\", \"limit\": 20}")"
echo "$JOB_OK_JSON"
JOB_OK="$(printf '%s' "$JOB_OK_JSON" | json_field job_id)"
START_TS="$(date +%s)"
S1="$(wait_status "$JOB_OK")"
ELAPSED=$(( $(date +%s) - START_TS ))
echo "job_id=$JOB_OK final status: $S1 (${ELAPSED}s)"
if [ "$S1" != "succeeded" ]; then
  curl -s "$BASE/jobs/$JOB_OK" | python3 -m json.tool
  exit 1
fi
show_top "$JOB_OK" 8
check_tie_order "$JOB_OK"

say "2) job asking for more than the 512MB total quota -> rejected 422"
curl -s -o /dev/null -w 'http_status=%{http_code}\n' -X POST "$BASE/jobs" \
  -H 'content-type: application/json' \
  -d "{\"date_from\": \"$FROM\", \"date_to\": \"$TO\", \"max_spill\": \"600MB\"}"

say "3) two 400MB jobs against a 512MB pool -> second waits, then cancel it"
J1="$(post_job "{\"date_from\": \"$FROM\", \"date_to\": \"$TO\", \"max_spill\": \"400MB\", \"limit\": 10}" | json_field job_id)"
J2="$(post_job "{\"date_from\": \"$FROM\", \"date_to\": \"$TO\", \"max_spill\": \"400MB\", \"limit\": 10}" | json_field job_id)"
echo "job1=$J1 job2=$J2"
for i in 1 2 3 4 5 6 7 8 9 10; do
  s1="$(curl -s "$BASE/jobs/$J1" | json_field status)"
  s2="$(curl -s "$BASE/jobs/$J2" | json_field status)"
  echo "  poll#$i  job1=$s1  job2=$s2"
  if [ "$s1" = running ] && [ "$s2" = queued ]; then
    echo "quota while job1 holds 400MB (job2 is queued):"
    curl -s "$BASE/quota"; echo
    break
  fi
  sleep 0.2
done
echo "cancelling the queued job2..."
curl -s -X POST "$BASE/jobs/$J2/cancel" | python3 -m json.tool | grep -E '"(status|message)"'
echo "job2 result must be unavailable:"
curl -s -o /dev/null -w 'http_status=%{http_code}\n' "$BASE/jobs/$J2/result"
echo "waiting for job1 to finish..."
S3="$(wait_status "$J1")"; echo "job1 final: $S3"
[ "$S3" = succeeded ] || { curl -s "$BASE/jobs/$J1" | python3 -m json.tool; exit 1; }

say "4) HEADLINE: same 128MB memory config + the original 8MB spill quota"
echo "The legacy wide ORDER BY over long paths spilled/blew past 8MB (see step 5)."
echo "The refactored narrow sort + pinned enrichment should now SUCCEED:"
JOB_HL="$(post_job "{
  \"date_from\": \"$FROM\", \"date_to\": \"$TO\",
  \"max_spill\": \"8MB\", \"limit\": 20}" | json_field job_id)"
echo "job_id=$JOB_HL"
START_TS="$(date +%s)"
S4="$(wait_status "$JOB_HL")"
ELAPSED=$(( $(date +%s) - START_TS ))
echo "final status: $S4 (${ELAPSED}s)  [expected succeeded after the refactor]"
curl -s "$BASE/jobs/$JOB_HL" | python3 -c 'import sys,json; d=json.load(sys.stdin); print("row_count:",d["row_count"]," error:",d["error"])'
if [ "$S4" = succeeded ]; then
  show_top "$JOB_HL" 5
else
  echo "!! headline job did not succeed; details:"
  curl -s "$BASE/jobs/$JOB_HL" | python3 -m json.tool
fi

say "quota after everything (expect full pool back)"
curl -s "$BASE/quota"; echo

if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
  say "5) measured legacy-vs-new comparison under 128MB mem + 8MB cap (Docker)"
  ( cd "$ROOT" && docker compose run --rm --no-build api \
      python scripts/bench_compare.py --data-dir /data --cap 8MB \
      --spill-root /spill/bench ) || echo "bench step failed (see output above)"

  say "6) atomic same-name Parquet replacement -> job fails, result 409 (Docker)"
  ( cd "$ROOT" && docker compose run --rm swapcheck ) \
    || echo "swap check did not pass in this environment (see scripts/swap_check.py)"
else
  say "5/6) Docker not available on host; run these inside the compose stack:"
  cat <<'EOF'
  docker compose run --rm api python scripts/bench_compare.py --cap 8MB
  docker compose run --rm swapcheck
  # Tight-memory reminder that the spill guard still classifies overflow:
  docker compose run --rm api python scripts/bench_compare.py \
      --memory-limit 16MB --cap 8MB
EOF
fi

say "demo complete"
