#!/usr/bin/env bash
# Smoke test of a fresh installation (E10-4): register a pipeline through the
# API, run it on a worker, and check the run, its evidence and the metrics.
#
#   scripts/deploy-smoke.sh BASE_URL API_TOKEN METRICS_TOKEN SOURCE_CSV SINK_PARQUET
#
# SOURCE_CSV must exist where the workers run, with columns id,amount.
set -euo pipefail

base=${1:?BASE_URL}; token=${2:?API_TOKEN}; metrics=${3:?METRICS_TOKEN}
source_path=${4:?SOURCE_CSV}; sink_path=${5:?SINK_PARQUET}
auth=(-H "Authorization: Bearer ${token}")

curl -fsS "$base/readyz" >/dev/null
cat > /tmp/smoke.yaml <<YAML
apiVersion: platform/v2
kind: Pipeline
metadata: { name: smoke }
spec:
  lifecycle: one_time
  source: { connector: csv, config: { path: '${source_path}' } }
  transformations:
    - { type: cast, field: amount, to: integer }
    - { type: filter, expression: "amount > 0" }
  sink: { connector: parquet, config: { path: '${sink_path}' } }
YAML
curl -fsS "${auth[@]}" -H 'Content-Type: application/yaml' --data-binary @/tmp/smoke.yaml "$base/v1/pipelines" >/dev/null
job=$(curl -fsS "${auth[@]}" -X POST "$base/v1/pipelines/smoke/runs" | jq -r .id)
echo "queued job $job"
for _ in $(seq 1 90); do
  state=$(curl -fsS "${auth[@]}" "$base/v1/runs/$job" | jq -r .state)
  case "$state" in
    succeeded) break ;;
    failed|cancelled) curl -fsS "${auth[@]}" "$base/v1/runs/$job"; exit 1 ;;
  esac
  sleep 2
done
run=$(curl -fsS "${auth[@]}" "$base/v1/runs/$job")
echo "$run" | jq -e '.state == "succeeded" and .rows_written > 0 and any(.artifacts[]; .name == "evidence.json") and any(.artifacts[]; .name == "plan.json")' >/dev/null
curl -fsS "${auth[@]}" "$base/v1/runs/$job/artifacts/evidence.json" | jq -e '.status == "succeeded"' >/dev/null
curl -fsS -H "Authorization: Bearer ${metrics}" "$base/metrics" | grep -q '^cdp_runs_total{pipeline="smoke",outcome="succeeded"} 1$'
curl -fsS "${auth[@]}" "$base/v1/audit?action=run.trigger" | jq -e 'map(select(.outcome == "succeeded")) | length >= 1' >/dev/null
echo "smoke test passed: job $job wrote $(echo "$run" | jq .rows_written) rows"
