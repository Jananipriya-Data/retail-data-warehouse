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
if not src["gold_table"].startswith("fact_"):
    job.commit()
    sys.exit(0)

silver_path = f"s3://{bucket}/silver/{src['silver_table']}/"
gold_path = f"s3://{bucket}/gold/{src['gold_table']}/"
silver = spark.read.parquet(silver_path)

meta_cols = {"dt", "run_id", "source_id", "ingest_ts", "op", "event_seq", "pk", "event_ts"}
fact = silver.drop(*[c for c in meta_cols if c in silver.columns])
entity = src["entity"]
if entity == "inventory":
    fact = fact.withColumn("as_of_date", F.to_date(F.col("as_of_date")))
    fact.write.mode("overwrite").partitionBy("as_of_date").parquet(gold_path)
elif entity == "order_line":
    fact = fact.withColumn("order_date", F.to_date(F.col("order_date")))
    fact.write.mode("overwrite").partitionBy("order_date").parquet(gold_path)
else:
    fact.write.mode("overwrite").parquet(gold_path)

job.commit()