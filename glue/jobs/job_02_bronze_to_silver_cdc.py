import sys
import json

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from pyspark.sql.window import Window


def explode_cdc_to_rows(df):
    after_type = next(f.dataType for f in df.schema.fields if f.name == "after_row")
    if isinstance(after_type, StringType):
        json_col = F.coalesce(F.col("after_row"), F.col("before_row"))
    else:
        json_col = F.coalesce(F.to_json(F.col("after_row")), F.to_json(F.col("before_row")))
    sample = df.filter(json_col.isNotNull()).select(json_col.alias("_payload_json")).limit(1).collect()
    if not sample:
        raise ValueError("No CDC payload rows after filtering")
    payload_schema = F.schema_of_json(F.lit(sample[0]["_payload_json"]))
    return (
        df.filter(json_col.isNotNull())
        .withColumn("payload", F.from_json(json_col, payload_schema))
        .select(
            "op",
            "pk",
            "event_ts",
            "event_seq",
            "source_id",
            "run_id",
            "ingest_ts",
            F.col("payload.*"),
        )
    )


def dedupe_events(df, pk_cols):
    w = Window.partitionBy(*[F.col(c) for c in pk_cols]).orderBy(
        F.col("event_ts").desc(), F.col("event_seq").desc()
    )
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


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
pk_cols = src["pk_columns"]
bronze_path = f"s3://{bucket}/bronze/{src['bronze_table']}/"
silver_path = f"s3://{bucket}/silver/{src['silver_table']}/"

bronze = spark.read.parquet(bronze_path)
bronze = bronze.filter(F.col("run_id") == run_id)

if src.get("format") == "cdc_json":
    silver = explode_cdc_to_rows(bronze)
    silver = dedupe_events(silver, pk_cols).drop("op", "pk")
else:
    silver = bronze.drop("dt")

silver = silver.withColumn("dt", F.date_format(F.current_timestamp(), "yyyy-MM-dd"))
silver.write.mode("overwrite").partitionBy("dt").parquet(silver_path)

wm_path = f"s3://{bucket}/meta/watermarks/{source_id}.json"
wm = {"source_id": source_id, "run_id": run_id, "rows": silver.count(), "wm_col": src["watermark_column"]}
spark.createDataFrame([wm]).coalesce(1).write.mode("overwrite").json(wm_path)

job.commit()