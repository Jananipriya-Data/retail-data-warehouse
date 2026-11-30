import sys
import json

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET_NAME", "RUN_ID"])
sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

bucket = args["BUCKET_NAME"]
run_id = args["RUN_ID"]

results = []
try:
    sales = spark.read.parquet(f"s3://{bucket}/gold/fact_sales/")
    payments = spark.read.parquet(f"s3://{bucket}/gold/fact_payment/")
    sales_sum = sales.agg(F.sum("line_amount").alias("v")).collect()[0]["v"] or 0
    pay_sum = payments.agg(F.sum("amount").alias("v")).collect()[0]["v"] or 0
    results.append(
        {
            "check": "sales_vs_payments_total",
            "sales_sum": float(sales_sum),
            "payments_sum": float(pay_sum),
            "delta": float(sales_sum) - float(pay_sum),
            "run_id": run_id,
            "status": "pass" if abs(float(sales_sum) - float(pay_sum)) < 1.0 else "warn",
        }
    )
except Exception as e:
    results.append({"check": "sales_vs_payments_total", "status": "error", "error": str(e), "run_id": run_id})

from datetime import date

out_path = f"s3://{bucket}/meta/reconciliation/dt={date.today().isoformat()}/"
spark.createDataFrame(results).write.mode("append").json(out_path)
spark.createDataFrame([{"job_name": args["JOB_NAME"], "run_id": run_id, "rows": len(results)}]).write.mode(
    "append"
).json(f"s3://{bucket}/meta/audit_log/")

job.commit()