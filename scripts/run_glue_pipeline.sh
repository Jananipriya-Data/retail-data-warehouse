#!/usr/bin/env bash
set -euo pipefail
export PATH="$HOME/.local/bin:$PATH"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
GUARD="$ROOT/scripts/aws_free_plan_guard.sh"
PROFILE="${1:-sidequest}"
REGION=ap-southeast-2
RUN_ID="${2:-deploy-$(date +%Y%m%d-%H%M%S)}"
export AWS_PROFILE="$PROFILE" AWS_REGION="$REGION"

ESTIMATE=$(python3 -c "import json; print(json.load(open('$ROOT/config/cost_budget.json'))['default_glue_run_estimate_usd'])")

wait_job_slot() {
  local job="$1"
  while true; do
    local running
    running=$(aws glue get-job-runs --job-name "$job" --max-results 5 --region "$REGION" --profile "$PROFILE" \
      --query 'length([?JobRunState==`RUNNING` || JobRunState==`STARTING` || JobRunState==`STOPPING`][])' --output text 2>/dev/null || echo 1)
    [[ "$running" == "0" ]] && break
    echo "Waiting for $job slot (concurrent runs: $running)..."
    sleep 10
  done
}

start() {
  local job="$1"; shift
  local extra="" op_label="$job"
  while [[ $# -gt 0 ]]; do
    extra+=",\"$1\":\"$2\""
    op_label+=" $2"
    shift 2
  done
  "$GUARD" pre --estimate "$ESTIMATE" --op "glue $op_label RUN_ID=$RUN_ID"
  wait_job_slot "$job"
  echo "Starting $job RUN_ID=$RUN_ID"
  aws glue start-job-run --job-name "$job" --region "$REGION" --profile "$PROFILE" \
    --arguments="{\"--RUN_ID\":\"$RUN_ID\"${extra}}" \
    --query JobRunId --output text
}

wait_job() {
  local job="$1" run_id="$2"
  local op_label="$job"
  while true; do
    state=$(aws glue get-job-run --job-name "$job" --run-id "$run_id" --region "$REGION" --profile "$PROFILE" \
      --query 'JobRun.JobRunState' --output text)
    sec=$(aws glue get-job-run --job-name "$job" --run-id "$run_id" --region "$REGION" --profile "$PROFILE" \
      --query 'JobRun.ExecutionTime' --output text)
    echo "$job run $run_id -> $state (${sec}s)"
    [[ "$state" == "SUCCEEDED" ]] && {
      "$GUARD" post --op "glue $job $run_id" --run-seconds "$sec"
      return 0
    }
    [[ "$state" == "FAILED" || "$state" == "STOPPED" || "$state" == "TIMEOUT" ]] && {
      "$GUARD" post --op "glue $job $run_id FAILED" --run-seconds "$sec"
      return 1
    }
    sleep 15
  done
}

SOURCES=(api_products pg_customers pg_orders pg_payments erp_suppliers erp_inventory mkt_clickstream)
DIMS=(api_products pg_customers erp_suppliers)
FACTS=(pg_orders pg_payments erp_inventory mkt_clickstream)

for src in "${SOURCES[@]}"; do
  r=$(start retail_01_raw_to_bronze --SOURCE_ID "$src")
  wait_job retail_01_raw_to_bronze "$r"
done

for src in "${SOURCES[@]}"; do
  r=$(start retail_02_bronze_to_silver --SOURCE_ID "$src")
  wait_job retail_02_bronze_to_silver "$r"
done

for src in "${DIMS[@]}"; do
  r=$(start retail_03_silver_gold_dims --SOURCE_ID "$src")
  wait_job retail_03_silver_gold_dims "$r"
done

for src in "${FACTS[@]}"; do
  r=$(start retail_04_silver_gold_facts --SOURCE_ID "$src")
  wait_job retail_04_silver_gold_facts "$r"
done

if [[ "${RUN_DQ:-0}" == "1" ]]; then
  r=$(start retail_05_dq_reconcile)
  wait_job retail_05_dq_reconcile "$r"
else
  echo "Skipping job_05 DQ (set RUN_DQ=1 to enable)."
fi
echo "Pipeline complete RUN_ID=$RUN_ID"