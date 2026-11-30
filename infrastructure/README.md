# AWS deployment (requires explicit approval)

## Cost controls

- Glue workers: **G.1X**, **NumberOfWorkers: 2**
- **MaxRetries: 0**
- Avoid crawlers unless necessary (10-minute minimum charge)

## Suggested bucket name

`s3://sidequest-retail-dwh-<account-id>-apse2/`

Create only after reviewing `docs/architecture.md` and confirming credit balance.

```bash
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text --profile <profile>)
BUCKET="sidequest-retail-dwh-${ACCOUNT_ID}-apse2"
aws s3api create-bucket --bucket "$BUCKET" --region ap-southeast-2 \
  --create-bucket-configuration LocationConstraint=ap-southeast-2 --profile <profile>
```

## Upload assets

```bash
aws s3 sync config/ "s3://$BUCKET/config/" --profile <profile>
aws s3 sync glue/ "s3://$BUCKET/scripts/glue/" --profile <profile>
```

## Glue job registration

Use console or CLI `create-job` with:

- `GlueVersion`: 4.0
- `WorkerType`: G.1X
- `NumberOfWorkers`: 2
- `Command.ScriptLocation`: `s3://$BUCKET/scripts/glue/jobs/job_01_raw_to_bronze.py`
- `DefaultArguments`: `--additional-python-modules` none; pass `--BUCKET_NAME`, `--SOURCE_ID`, `--RUN_ID`

See `glue_job_defs/job_parameters.json` for argument templates per source.

## Run order

1. Local + `local/*.py` land raw files
2. `job_01` per source
3. `job_02` per source
4. `job_03` for dim sources, `job_04` for facts
5. `job_05` reconcile