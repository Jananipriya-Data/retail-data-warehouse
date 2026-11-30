#!/usr/bin/env bash
set -euo pipefail
export PATH="$HOME/.local/bin:$PATH"
PROFILE="${1:-sidequest}"
REGION=ap-southeast-2
ACCOUNT=877189565402
BUCKET="sidequest-retail-dwh-${ACCOUNT}-apse2"
ASSETS="aws-glue-assets-${ACCOUNT}-${REGION}"
ROLE="arn:aws:iam::${ACCOUNT}:role/service-role/AWSGlueServiceRole"

create_job() {
  local name="$1" script="$2"
  if aws glue get-job --name "$name" --region "$REGION" --profile "$PROFILE" &>/dev/null; then
    echo "Job exists: $name"
    return 0
  fi
  aws glue create-job --name "$name" --role "$ROLE" --region "$REGION" --profile "$PROFILE" \
    --glue-version "4.0" \
    --number-of-workers 2 \
    --worker-type G.1X \
    --max-retries 0 \
    --timeout 30 \
    --command "Name=glueetl,ScriptLocation=s3://${ASSETS}/scripts/retail-jobs/${script},PythonVersion=3" \
    --default-arguments "{
      \"--job-language\": \"python\",
      \"--TempDir\": \"s3://${BUCKET}/temp/\",
      \"--enable-metrics\": \"true\",
      \"--enable-continuous-cloudwatch-log\": \"true\",
      \"--BUCKET_NAME\": \"${BUCKET}\"
    }"
  echo "Created $name"
}

create_job retail_01_raw_to_bronze job_01_raw_to_bronze.py
create_job retail_02_bronze_to_silver job_02_bronze_to_silver_cdc.py
create_job retail_03_silver_gold_dims job_03_silver_to_gold_dims.py
create_job retail_04_silver_gold_facts job_04_silver_to_gold_facts.py
create_job retail_05_dq_reconcile job_05_dq_and_reconcile.py