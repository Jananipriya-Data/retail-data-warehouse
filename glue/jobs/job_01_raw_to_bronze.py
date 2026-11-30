import sys
import json

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, MapType, StructType


def flatten_complex_columns(df):
    for field in df.schema.fields:
        if isinstance(field.dataType, (StructType, ArrayType, MapType)):
            df = df.withColumn(field.name, F.to_json(F.col(field.name)))
    return df

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET_NAME", "SOURCE_ID", "RUN_ID"])
sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

bucket = args["BUCKET_NAME"]
source_id = args["SOURCE_ID"]
run_id = args["RUN_ID"]

registry = json.loads("\n".join(spark.sparkContext.textFile(f"s3://{bucket}/config/pipeline_registry.json").collect()))
src = next(s for s in registry["sources"] if s["source_id"] == source_id)
raw_path = f"s3://{bucket}/{src['raw_prefix']}/"
bronze_path = f"s3://{bucket}/bronze/{src['bronze_table']}/"

fmt = src.get("format", "json")
if fmt == "csv":
    df = spark.read.option("header", True).csv(raw_path)
elif fmt == "cdc_json":
    df = spark.read.json(raw_path)
    df = df.select(
        F.col("op"),
        F.col("pk"),
        F.col("before_row"),
        F.col("after_row"),
        F.col("event_ts"),
        F.col("id").alias("event_seq"),
    )
else:
    df = spark.read.option("multiLine", "true").option("recursiveFileLookup", "true").json(raw_path)
    if source_id == "api_products" and "products" in df.columns:
        df = df.select(F.explode("products").alias("p")).select("p.*")

df = flatten_complex_columns(df)
df = df.withColumn("run_id", F.lit(run_id)).withColumn("source_id", F.lit(source_id)).withColumn(
    "ingest_ts", F.current_timestamp()
)
df = df.withColumn("dt", F.date_format(F.current_timestamp(), "yyyy-MM-dd"))

row_count = df.count()
if row_count == 0:
    raise ValueError(f"No rows at {raw_path}")

df.write.mode("append").partitionBy("dt", "source_id").parquet(bronze_path)

job.commit()