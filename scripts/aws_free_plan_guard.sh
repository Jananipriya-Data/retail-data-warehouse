#!/usr/bin/env bash
# Free-plan safety gate: block billable work if credits/plan/caps would be exceeded.
# Usage:
#   ./scripts/aws_free_plan_guard.sh pre  --estimate 0.25 --op "glue retail_01 pg_orders"
#   ./scripts/aws_free_plan_guard.sh post --op "glue retail_01 pg_orders" [--run-seconds 79]
#   ./scripts/aws_free_plan_guard.sh status
set -euo pipefail
export PATH="$HOME/.local/bin:$PATH"

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BUDGET="$ROOT/config/cost_budget.json"
LEDGER="$ROOT/.local/aws_cost_ledger.json"
PROFILE="${AWS_PROFILE:-sidequest}"
REGION="${AWS_REGION:-ap-southeast-2}"
CE_REGION=us-east-1

mkdir -p "$(dirname "$LEDGER")"

read_budget() {
  python3 - "$BUDGET" <<'PY'
import json, sys
with open(sys.argv[1]) as f:
    print(json.dumps(json.load(f)))
PY
}

glue_metered_usd() {
  local total_sec="$1"
  local workers rate
  workers=$(python3 -c "import json; print(json.load(open('$BUDGET'))['glue_workers'])")
  rate=$(python3 -c "import json; print(json.load(open('$BUDGET'))['glue_dpu_hour_rate_usd_apse2'])")
  awk -v s="$total_sec" -v w="$workers" -v r="$rate" 'BEGIN { printf "%.6f", s * w * r / 3600 }'
}

sum_glue_execution_seconds() {
  local total=0 sec
  for j in retail_01_raw_to_bronze retail_02_bronze_to_silver retail_03_silver_gold_dims \
    retail_04_silver_gold_facts retail_05_dq_reconcile; do
    sec=$(aws glue get-job-runs --job-name "$j" --max-results 50 --region "$REGION" --profile "$PROFILE" \
      --query 'sum(JobRuns[*].ExecutionTime)' --output text 2>/dev/null || echo 0)
    [[ "$sec" == "None" || -z "$sec" ]] && sec=0
    total=$((total + sec))
  done
  echo "$total"
}

fetch_plan() {
  aws freetier get-account-plan-state --profile "$PROFILE" --region "$REGION" --output json
}

ledger_init() {
  if [[ ! -f "$LEDGER" ]]; then
    echo '{"version":1,"glue_execution_seconds":0,"glue_metered_usd_est":0,"operations":[]}' >"$LEDGER"
  fi
}

ledger_update_from_aws() {
  ledger_init
  local sec usd
  sec=$(sum_glue_execution_seconds)
  usd=$(glue_metered_usd "$sec")
  python3 - "$LEDGER" "$sec" "$usd" <<'PY'
import json, sys
path, sec, usd = sys.argv[1], int(sys.argv[2]), float(sys.argv[3])
with open(path) as f:
    data = json.load(f)
data["glue_execution_seconds"] = sec
data["glue_metered_usd_est"] = usd
with open(path, "w") as f:
    json.dump(data, f, indent=2)
PY
}

ledger_append_op() {
  local op="$1" est="${2:-0}" actual="${3:-}"
  python3 - "$LEDGER" "$op" "$est" "$actual" <<'PY'
import json, sys, datetime
path, op, est, actual = sys.argv[1], sys.argv[2], float(sys.argv[3]), sys.argv[4]
with open(path) as f:
    data = json.load(f)
data.setdefault("operations", []).append({
    "ts": datetime.datetime.utcnow().replace(microsecond=0).isoformat() + "Z",
    "op": op,
    "estimate_usd": est,
    "actual_note": actual or None,
})
with open(path, "w") as f:
    json.dump(data, f, indent=2)
PY
}

print_status() {
  ledger_update_from_aws
  local plan_json credits cap reserve spent
  plan_json=$(fetch_plan)
  credits=$(echo "$plan_json" | python3 -c "import json,sys; d=json.load(sys.stdin); print(d['accountPlanRemainingCredits']['amount'])")
  cap=$(python3 -c "import json; print(json.load(open('$BUDGET'))['project_spend_cap_usd'])")
  reserve=$(python3 -c "import json; print(json.load(open('$BUDGET'))['stop_reserve_usd'])")
  spent=$(python3 -c "import json; print(json.load(open('$LEDGER'))['glue_metered_usd_est'])")
  echo "=== Free plan status ($PROFILE) ==="
  echo "$plan_json" | python3 -c "import json,sys; d=json.load(sys.stdin); print(f\"Plan: {d['accountPlanType']} / {d['accountPlanStatus']}\"); print(f\"API remaining credits: \${d['accountPlanRemainingCredits']['amount']:.2f}\")"
  echo "Project spend cap: \$${cap} | Reserve (untouchable): \$${reserve}"
  echo "Tracked Glue (metered est.): \$${spent}"
  awk -v c="$credits" -v s="$spent" -v cap="$cap" -v r="$reserve" 'BEGIN {
    headroom_credit = c - s;
    headroom_cap = cap - s;
    printf "Headroom vs credits: $%.2f | vs project cap: $%.2f\n", headroom_credit, headroom_cap;
    printf "Safe to run (~default Glue est.): %s\n", (s + 0.25 <= cap - 0.01 && s + 0.25 <= c - r) ? "YES" : "NO";
  }'
}

cmd_pre() {
  local estimate="" op=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --estimate) estimate="$2"; shift 2 ;;
      --op) op="$2"; shift 2 ;;
      *) echo "Unknown arg: $1" >&2; exit 2 ;;
    esac
  done
  [[ -z "$estimate" ]] && estimate=$(python3 -c "import json; print(json.load(open('$BUDGET'))['default_glue_run_estimate_usd'])")
  [[ -z "$op" ]] && { echo "pre requires --op" >&2; exit 2; }

  local plan type status credits cap reserve max_single spent
  plan=$(fetch_plan)
  type=$(echo "$plan" | python3 -c "import json,sys; print(json.load(sys.stdin)['accountPlanType'])")
  status=$(echo "$plan" | python3 -c "import json,sys; print(json.load(sys.stdin)['accountPlanStatus'])")
  credits=$(echo "$plan" | python3 -c "import json,sys; print(json.load(sys.stdin)['accountPlanRemainingCredits']['amount'])")
  cap=$(python3 -c "import json; print(json.load(open('$BUDGET'))['project_spend_cap_usd'])")
  reserve=$(python3 -c "import json; print(json.load(open('$BUDGET'))['stop_reserve_usd'])")
  max_single=$(python3 -c "import json; print(json.load(open('$BUDGET'))['max_single_operation_estimate_usd'])")
  ledger_update_from_aws
  spent=$(python3 -c "import json; print(json.load(open('$LEDGER'))['glue_metered_usd_est'])")

  echo "[PRE] $op | estimate=\$${estimate}"

  if [[ "$type" != "FREE" ]]; then
    echo "BLOCKED: account plan is $type (not FREE). No billable execution." >&2
    exit 10
  fi
  if [[ "$status" != "ACTIVE" ]]; then
    echo "BLOCKED: account plan status is $status. No billable execution." >&2
    exit 11
  fi

  awk -v e="$estimate" -v ms="$max_single" 'BEGIN { if (e+0 > ms+0) exit 1 }' || {
    echo "BLOCKED: estimate \$${estimate} exceeds single-op max \$${max_single}." >&2
    exit 12
  }

  local new_total
  new_total=$(awk -v s="$spent" -v e="$estimate" 'BEGIN { print s + e }')
  awk -v nt="$new_total" -v cap="$cap" 'BEGIN { if (nt > cap) exit 1 }' || {
    echo "BLOCKED: would exceed project spend cap (\$${spent} + \$${estimate} > \$${cap})." >&2
    exit 13
  }

  awk -v nt="$new_total" -v c="$credits" -v r="$reserve" 'BEGIN { if (nt > c - r) exit 1 }' || {
    echo "BLOCKED: would exceed remaining credits minus reserve (\$${credits} - \$${reserve})." >&2
    exit 14
  }

  echo "OK: within FREE plan, project cap, and credit reserve."
  print_status
}

cmd_post() {
  local op="" run_seconds=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --op) op="$2"; shift 2 ;;
      --run-seconds) run_seconds="$2"; shift 2 ;;
      *) echo "Unknown arg: $1" >&2; exit 2 ;;
    esac
  done
  [[ -z "$op" ]] && { echo "post requires --op" >&2; exit 2; }

  ledger_update_from_aws
  local note=""
  if [[ -n "$run_seconds" ]]; then
    note="glue_wall_sec=$run_seconds est_usd=$(glue_metered_usd "$run_seconds")"
  fi
  ledger_append_op "$op" "0" "$note"
  echo "[POST] $op"
  print_status

  local cap spent
  cap=$(python3 -c "import json; print(json.load(open('$BUDGET'))['project_spend_cap_usd'])")
  spent=$(python3 -c "import json; print(json.load(open('$LEDGER'))['glue_metered_usd_est'])")
  awk -v s="$spent" -v cap="$cap" 'BEGIN { if (s > cap) exit 1 }' || {
    echo "ALERT: tracked spend \$${spent} is above project cap \$${cap}. Stop further billable work." >&2
    exit 20
  }
}

case "${1:-status}" in
  pre) shift; cmd_pre "$@" ;;
  post) shift; cmd_post "$@" ;;
  status|*) shift 2>/dev/null || true; print_status ;;
esac