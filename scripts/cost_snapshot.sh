#!/usr/bin/env bash
# Read-only snapshot: Free plan credits + estimated Glue spend from job run durations.
set -euo pipefail
export PATH="$HOME/.local/bin:$PATH"
PROFILE="${1:-sidequest}"
REGION_GUESS=ap-southeast-2
CE_REGION=us-east-1

echo "=== Account plan (credits) ==="
aws freetier get-account-plan-state --profile "$PROFILE" --region "$REGION_GUESS" \
  --query '{plan:accountPlanType,status:accountPlanStatus,credits:accountPlanRemainingCredits,expires:accountPlanExpirationDate}' \
  --output table 2>/dev/null || echo "(freetier API unavailable)"

echo ""
echo "=== Cost Explorer: month-to-date (all services, estimated) ==="
START=$(date -u +%Y-%m-01)
END=$(date -u -v+1d +%Y-%m-%d 2>/dev/null || date -u -d "tomorrow" +%Y-%m-%d)
aws ce get-cost-and-usage --time-period "Start=$START,End=$END" --granularity MONTHLY \
  --metrics UnblendedCost --profile "$PROFILE" --region "$CE_REGION" \
  --query 'ResultsByTime[0].Total.UnblendedCost' --output text 2>/dev/null || echo "n/a"

echo ""
echo "=== Glue job runs (execution seconds → rough USD @ G.1X×2, ~\$0.88/DPU-hr) ==="
GLUE_JOBS=(retail_01_raw_to_bronze retail_02_bronze_to_silver retail_03_silver_gold_dims retail_04_silver_gold_facts retail_05_dq_reconcile)
total_sec=0
for j in "${GLUE_JOBS[@]}"; do
  sec=$(aws glue get-job-runs --job-name "$j" --max-results 50 --region ap-southeast-2 --profile "$PROFILE" \
    --query 'sum(JobRuns[*].ExecutionTime)' --output text 2>/dev/null || echo 0)
  [[ "$sec" == "None" || -z "$sec" ]] && sec=0
  total_sec=$((total_sec + sec))
  printf "  %-28s %4s sec\n" "$j" "$sec"
done
# 2 workers × ~0.44 USD/DPU-hour in ap-southeast-2
est=$(awk -v s="$total_sec" 'BEGIN { printf "%.4f", s * 2 * 0.44 / 3600 }')
echo "  Total execution: ${total_sec}s → ~\$${est} metered (credit applies; CE lags 24h+)"