# Multi-Source Retail Data Warehouse

**Author:** Jananipriya Sankaran · [GitHub @Jananipriya-Data](https://github.com/Jananipriya-Data)

I built this project to practice a full analytics pipeline on AWS: landing multi-source retail data, running PySpark ETL in Glue, and publishing gold tables for Athena. Everything runs in **`ap-southeast-2`**.

## What it does

- **Medallion design** on S3: raw → bronze → silver → gold  
- **Sources:** REST product API, PostgreSQL OLTP with **CDC** outbox, plus ERP and marketing samples in the repo  
- **Patterns:** CDC merge, **SCD Type 2** dimensions, partitioned **fact** sales  
- **Orchestration:** metadata file `config/pipeline_registry.json` (no hard-coded source list in every job)  
- **Production demo:** gold tables `dim_product`, `dim_customer`, `fact_sales` (three feeds enabled; four more defined for extension)

## Tech stack

| Area | Tools |
|------|--------|
| Storage | Amazon S3 |
| ETL | AWS Glue 4.0, PySpark, G.1X × 2 workers |
| Query | Amazon Athena (external tables on gold Parquet) |
| Local OLTP | PostgreSQL 16 in Docker |
| Ingestion | Python (`requests`, `boto3`, `psycopg`) |

## Architecture

```mermaid
flowchart TB
  subgraph sources [Sources]
    API[Product API]
    PG[(PostgreSQL OLTP)]
    ERP[ERP files]
    MKT[Marketing events]
  end

  subgraph lake [S3 lakehouse]
    RAW[raw]
    BRZ[bronze]
    SLV[silver]
    GLD[gold]
  end

  subgraph etl [AWS Glue]
    J1[job 01]
    J2[job 02]
    J3[job 03 dims]
    J4[job 04 facts]
  end

  ATH[Athena]

  API --> RAW
  PG --> RAW
  ERP --> RAW
  MKT --> RAW
  RAW --> J1 --> BRZ --> J2 --> SLV
  SLV --> J3 --> GLD
  SLV --> J4 --> GLD
  GLD --> ATH
```

## Repository layout

| Path | Contents |
|------|-----------|
| `config/` | Pipeline registry, cost caps |
| `data/raw/` | Sample landed files |
| `docker/` | Postgres schema, seed data, CDC triggers |
| `glue/jobs/` | Five Glue scripts (raw → gold) |
| `glue/shared/` | CDC, SCD2, DQ helpers |
| `local/` | Ingest and CDC export scripts |
| `scripts/` | Deploy helpers, guarded Glue runs |
| `infrastructure/` | Job parameters, Athena DDL |

## Glue jobs

| Stage | Script |
|-------|--------|
| Raw → bronze | `job_01_raw_to_bronze.py` |
| Bronze → silver | `job_02_bronze_to_silver_cdc.py` |
| Silver → gold (dims) | `job_03_silver_to_gold_dims.py` |
| Silver → gold (facts) | `job_04_silver_to_gold_facts.py` |
| DQ (optional) | `job_05_dq_and_reconcile.py` |

## Run locally

```bash
docker compose -f docker/docker-compose.yml up -d
pip install -r local/requirements.txt
python local/ingest_dummyjson.py
python local/pg_cdc_to_s3.py --local-only
python local/generate_erp_and_marketing.py
```

## Run on AWS

Use your own profile and bucket (see `infrastructure/README.md`). Example helpers:

```bash
./scripts/aws_free_plan_guard.sh status
./scripts/run_finish_fast.sh <profile> <run-id>
./scripts/athena_setup_gold.sh <profile>
```

**Interview / demo script:** see `docs/PROJECT_DEMO.md`.

## License

This repository is provided for portfolio and interview purposes. Contact: **jananipriyasankaran25@gmail.com**