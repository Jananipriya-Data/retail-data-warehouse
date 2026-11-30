#!/usr/bin/env bash
# Read-only AWS checks — no creates/updates/deletes.
set -euo pipefail

PROFILE="${1:-}"
REGION="${2:-ap-southeast-2}"

if [[ -z "$PROFILE" ]]; then
  echo "Usage: $0 <aws_profile> [region]"
  exit 1
fi

echo "=== Identity ==="
aws sts get-caller-identity --profile "$PROFILE"

echo "=== Free plan state ==="
aws freetier get-account-plan-state --profile "$PROFILE" 2>/dev/null || echo "(freetier API unavailable — check AWS Settings)"

echo "=== Region config ==="
aws configure get region --profile "$PROFILE" || true

echo "=== IAM AWSGlueServiceRole ==="
aws iam get-role --role-name AWSGlueServiceRole --profile "$PROFILE"
aws iam list-attached-role-policies --role-name AWSGlueServiceRole --profile "$PROFILE"

echo "=== Glue (read) $REGION ==="
aws glue get-databases --region "$REGION" --profile "$PROFILE"
aws glue get-jobs --region "$REGION" --profile "$PROFILE" --max-records 5

echo "=== S3 (list buckets only) ==="
aws s3 ls --profile "$PROFILE"

echo "=== Athena workgroups $REGION ==="
aws athena list-work-groups --region "$REGION" --profile "$PROFILE"

echo "Done. Review Billing → Credits in AWS Settings before first Glue StartJobRun."