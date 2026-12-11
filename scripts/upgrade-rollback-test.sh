#!/usr/bin/env bash
# N-1 -> N upgrade and rollback (E10-6).
#
#   scripts/upgrade-rollback-test.sh <previous-pipeline-cli> <current-pipeline-cli>
#
# Needs CDP_CONTROL_URL (a PostgreSQL the control schema may be created in).
# The previous release creates the control database and runs a job; the
# current release migrates it in place and runs more jobs; the previous
# release is then started again against the upgraded database (the binary
# rollback of docs/runbooks/ROLLBACK.md) and must still work; the current
# release finishes. The audit hash chain is verified at every step.
set -euo pipefail

previous=${1:?usage: $0 <previous-pipeline-cli> <current-pipeline-cli>}
current=${2:?usage: $0 <previous-pipeline-cli> <current-pipeline-cli>}
: "${CDP_CONTROL_URL:?set CDP_CONTROL_URL}"

work=$(mktemp -d)
export CDP_CONTROL_SCHEMA="upg_$$"
export CDP_STATE_DIR="$work/state" CDP_EVIDENCE_DIR="$work/evidence"
trap 'command -v psql >/dev/null && psql "$CDP_CONTROL_URL" -qc "DROP SCHEMA IF EXISTS $CDP_CONTROL_SCHEMA CASCADE" || true; rm -rf "$work"' EXIT

printf 'id,v\n1,a\n2,b\n3,c\n' >"$work/in.csv"
cat >"$work/pipeline.yaml" <<YAML
apiVersion: platform/v2
kind: Pipeline
metadata: { name: upgrade-check }
spec:
  lifecycle: scheduled
  schedule: { cron: '0 2 * * *' }
  source: { connector: csv, config: { path: '$work/in.csv' } }
  sink: { connector: parquet, config: { path: '$work/out-{run_id}.parquet' } }
YAML

step() { printf '\n== %s\n' "$*"; }
fail() { printf 'FAILED: %s\n' "$*" >&2; exit 1; }

# Runs one job with the given release and checks the totals.
run_job() {
  local cli=$1 expected=$2
  "$cli" trigger upgrade-check >/dev/null
  "$cli" worker --once 2>&1 | grep -q 'failed=0' || fail "a job failed with $cli"
  local succeeded
  succeeded=$("$cli" jobs | grep -c ' succeeded ' || true)
  [ "$succeeded" -eq "$expected" ] || fail "expected $expected succeeded jobs, found $succeeded"
  "$cli" audit --verify | grep -q 'verified' || fail "the audit chain does not verify with $cli"
}

step "previous release creates the database and runs a job"
"$previous" register "$work/pipeline.yaml" >/dev/null
run_job "$previous" 1

step "current release migrates it in place and keeps the history"
"$current" jobs | grep -q 'upgrade-check' || fail "the earlier job is gone after the upgrade"
run_job "$current" 2

step "rollback: previous release against the upgraded database"
"$previous" jobs | grep -q 'upgrade-check' || fail "the previous release cannot read the upgraded database"
run_job "$previous" 3

step "current release again"
run_job "$current" 4

printf '\nupgrade and rollback passed (%s jobs)\n' 4
