import sys
import json

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET_NAME", "SOURCE_ID", "RUN_ID"])
sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

bucket = args["BUCKET_NAME"]
source_id = args["SOURCE_ID"]

registry = json.loads("\n".join(spark.sparkContext.textFile(f"s3://{bucket}/config/pipeline_registry.json").collect()))
src = next(s for s in registry["sources"] if s["source_id"] == source_id)
scd = str(src.get("scd_type", "0"))
if scd not in ("1", "2"):
    job.commit()
    sys.exit(0)

silver_path = f"s3://{bucket}/silver/{src['silver_table']}/"
gold_path = f"s3://{bucket}/gold/{src['gold_table']}/"
silver = spark.read.parquet(silver_path)
nk = src["pk_columns"][0]

if scd == "1":
    gold = silver.drop("dt", "run_id", "source_id", "ingest_ts")
    gold.write.mode("overwrite").parquet(gold_path)
else:
    track = src.get("scd_track_columns", [])
    hash_expr = F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in track]), 256)
    gold = (
        silver.withColumn("valid_from", F.current_timestamp())
        .withColumn("valid_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
        .withColumn("hash_diff", hash_expr)
        .withColumn("record_src", F.col("source_id"))
        .withColumn(f"{nk.replace('_id', '')}_sk", F.sha2(F.col(nk).cast("string"), 256))
    )
    gold.write.mode("overwrite").parquet(gold_path)

job.commit()