#!/usr/bin/env bash
# Run one Glue job with free-plan guard. Usage:
#   ./scripts/run_glue_one.sh retail_01_raw_to_bronze --SOURCE_ID pg_orders [--RUN_ID deploy-...]
set -euo pipefail
export PATH="$HOME/.local/bin:$PATH"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
GUARD="$ROOT/scripts/aws_free_plan_guard.sh"
PROFILE="${AWS_PROFILE:-sidequest}"
REGION=ap-southeast-2
ESTIMATE=$(python3 -c "import json; print(json.load(open('$ROOT/config/cost_budget.json'))['default_glue_run_estimate_usd'])")

JOB="$1"; shift
RUN_ID="deploy-$(date +%Y%m%d-%H%M%S)"
EXTRA_ARGS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --RUN_ID) RUN_ID="$2"; shift 2 ;;
    *) EXTRA_ARGS+=("$1" "$2"); shift 2 ;;
  esac
done

OP="glue $JOB"
for ((i=0; i<${#EXTRA_ARGS[@]}; i+=2)); do OP+=" ${EXTRA_ARGS[i]}=${EXTRA_ARGS[i+1]}"; done
OP+=" RUN_ID=$RUN_ID"

"$GUARD" pre --estimate "$ESTIMATE" --op "$OP"

while true; do
  n=$(aws glue get-job-runs --job-name "$JOB" --max-results 5 --region "$REGION" --profile "$PROFILE" \
    --query 'length(JobRuns[?JobRunState==`RUNNING` || JobRunState==`STARTING`])' --output text 2>/dev/null || echo 1)
  [[ "$n" == "0" ]] && break
  sleep 10
done

json="{\"--RUN_ID\":\"$RUN_ID\""
for ((i=0; i<${#EXTRA_ARGS[@]}; i+=2)); do
  json+=",\"${EXTRA_ARGS[i]}\":\"${EXTRA_ARGS[i+1]}\""
done
json+="}"

RUN=$(aws glue start-job-run --job-name "$JOB" --region "$REGION" --profile "$PROFILE" \
  --arguments "$json" --query JobRunId --output text)

while true; do
  st=$(aws glue get-job-run --job-name "$JOB" --run-id "$RUN" --region "$REGION" --profile "$PROFILE" \
    --query 'JobRun.JobRunState' --output text)
  sec=$(aws glue get-job-run --job-name "$JOB" --run-id "$RUN" --region "$REGION" --profile "$PROFILE" \
    --query 'JobRun.ExecutionTime' --output text)
  echo "$JOB $st ${sec}s"
  if [[ "$st" == "SUCCEEDED" ]]; then
    "$GUARD" post --op "$OP" --run-seconds "$sec"
    exit 0
  fi
  if [[ "$st" == "FAILED" || "$st" == "STOPPED" || "$st" == "TIMEOUT" ]]; then
    aws glue get-job-run --job-name "$JOB" --run-id "$RUN" --region "$REGION" --profile "$PROFILE" \
      --query 'JobRun.ErrorMessage' --output text
    "$GUARD" post --op "$OP FAILED" --run-seconds "$sec"
    exit 1
  fi
  sleep 12
done