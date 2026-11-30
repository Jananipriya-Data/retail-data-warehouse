#!/usr/bin/env bash
# Athena DDL for gold tables (~pennies per query). Free plan: run guard pre/post.
set -euo pipefail
export PATH="$HOME/.local/bin:$PATH"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PROFILE="${1:-sidequest}"
REGION=ap-southeast-2
BUCKET=sidequest-retail-dwh-877189565402-apse2
OUT="s3://${BUCKET}/athena-results/"
WG=primary

run_q() {
  local q="$1"
  local id
  id=$(aws athena start-query-execution --query-string "$q" --work-group "$WG" \
    --result-configuration "OutputLocation=${OUT}" --region "$REGION" --profile "$PROFILE" \
    --query 'QueryExecutionId' --output text)
  while true; do
    st=$(aws athena get-query-execution --query-execution-id "$id" --region "$REGION" --profile "$PROFILE" \
      --query 'QueryExecution.Status.State' --output text)
    [[ "$st" == "SUCCEEDED" ]] && return 0
    [[ "$st" == "FAILED" || "$st" == "CANCELLED" ]] && aws athena get-query-execution --query-execution-id "$id" \
      --region "$REGION" --profile "$PROFILE" --query 'QueryExecution.Status.StateChangeReason' --output text && return 1
    sleep 2
  done
}

echo "Athena setup (est. ~\$0.01–0.05 total, from \$100 credit)"
"$ROOT/scripts/aws_free_plan_guard.sh" pre --estimate 0.05 --op "athena DDL gold tables"

DDL=$(sed 's/--.*$//g' "$ROOT/infrastructure/athena/ddl/gold_tables.sql" | awk 'NF')
while IFS= read -r stmt; do
  [[ -z "$stmt" ]] && continue
  echo "Running: ${stmt:0:60}..."
  run_q "$stmt"
done <<< "$(echo "$DDL" | awk 'BEGIN{RS=";"} {gsub(/\n/," "); if(length($0)>3) print $0 ";"}')"

run_q "MSCK REPAIR TABLE retail_gold.fact_sales"
run_q "SELECT COUNT(*) AS order_lines FROM retail_gold.fact_sales"

"$ROOT/scripts/aws_free_plan_guard.sh" post --op "athena DDL gold tables"
echo "Athena retail_gold ready."