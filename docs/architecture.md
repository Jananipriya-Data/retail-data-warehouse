# Architecture summary

See project README and root plan for full design.

## Local first

1. `docker compose -f docker/docker-compose.yml up -d`
2. `pip install -r local/requirements.txt`
3. `python local/generate_erp_and_marketing.py`
4. `python local/ingest_dummyjson.py`
5. `python local/pg_cdc_to_s3.py --local-only`

## AWS second (approved)

Upload `data/` to S3 raw prefixes, register Glue jobs, run pipeline. Estimated metered spend: **$3–15** against **$100** credit.