# How I demo this project (5–8 minutes)

## Opening (30 seconds)

I explain that I designed a multi-source retail lakehouse on AWS: medallion layers on S3, Glue PySpark ETL, CDC from PostgreSQL, SCD2 product and customer dimensions, and a partitioned sales fact in gold. Sources are driven by `config/pipeline_registry.json` in **ap-southeast-2**.

## On GitHub

| I open | I explain |
|--------|-----------|
| README | Scope, stack, what I deployed to gold |
| `config/pipeline_registry.json` | Seven sources defined; three enabled for the live demo |
| `glue/jobs/` | Five jobs from raw through gold |
| `job_02_bronze_to_silver_cdc.py` | How I flatten CDC JSON and keep the latest row per key |
| `docker/init-sql/` | OLTP schema and outbox triggers that feed CDC |

## On AWS (optional)

| Console | What I show |
|---------|-------------|
| S3 | `gold/dim_product`, `dim_customer`, `fact_sales` |
| Glue | Job definitions and successful runs (G.1X × 2) |
| Athena | `retail_gold` after DDL |

Example SQL:

```sql
SELECT product_id, SUM(line_amount) AS revenue
FROM retail_gold.fact_sales
GROUP BY 1
ORDER BY revenue DESC
LIMIT 10;
```

## Honest scope

I enabled three feeds end-to-end for gold. Four other sources are in the registry and in `data/raw/` so I can extend the pipeline without rewriting job code. Job 05 (data quality) is in the repo but I skipped it in the time-boxed demo run.

## Questions I prepare for

| Question | My answer |
|----------|-----------|
| Why medallion? | Separate raw truth, cleaned silver, and curated gold |
| CDC flow | Postgres outbox → JSON events → bronze → deduped silver |
| Cost control | Glue worker size, run guards, Free plan credits |
| Scale next | Event-driven runs, Step Functions, more sources via registry only |