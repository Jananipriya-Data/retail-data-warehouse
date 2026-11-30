#!/usr/bin/env bash
# Fast finish: enabled sources in pipeline_registry, no job_05 DQ.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PROFILE="${1:-sidequest}"
RUN_ID="${2:-deploy-fast-$(date +%Y%m%d-%H%M)}"
export AWS_PROFILE="$PROFILE"

SOURCES=()
while IFS= read -r line; do SOURCES+=("$line"); done < <(python3 - <<'PY'
import json
from pathlib import Path
reg = json.loads(Path("config/pipeline_registry.json").read_text())
for s in reg["sources"]:
    if s.get("enabled", True):
        print(s["source_id"])
PY
)

dims=()
facts=()
for sid in "${SOURCES[@]}"; do
  gold=$(python3 -c "import json; r=json.load(open('$ROOT/config/pipeline_registry.json')); s=next(x for x in r['sources'] if x['source_id']=='$sid'); print(s['gold_table'])")
  if [[ "$gold" == dim_* ]]; then dims+=("$sid"); elif [[ "$gold" == fact_* ]]; then facts+=("$sid"); fi
done

echo "RUN_ID=$RUN_ID sources=${SOURCES[*]} (skip job_05 DQ)"
echo "Est. ${#SOURCES[@]} job_02 + ${#dims[@]} job_03 + ${#facts[@]} job_04 runs"

cd "$ROOT"
for src in "${SOURCES[@]}"; do
  "$ROOT/scripts/run_glue_one.sh" retail_02_bronze_to_silver --SOURCE_ID "$src" --RUN_ID "$RUN_ID"
done
for src in "${dims[@]}"; do
  "$ROOT/scripts/run_glue_one.sh" retail_03_silver_gold_dims --SOURCE_ID "$src" --RUN_ID "$RUN_ID"
done
for src in "${facts[@]}"; do
  "$ROOT/scripts/run_glue_one.sh" retail_04_silver_gold_facts --SOURCE_ID "$src" --RUN_ID "$RUN_ID"
done

"$ROOT/scripts/aws_free_plan_guard.sh" status
echo "Fast path complete (no DQ). RUN_ID=$RUN_ID"