from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def add_audit_columns(df: DataFrame, run_id: str, source_id: str) -> DataFrame:
    return (
        df.withColumn("run_id", F.lit(run_id))
        .withColumn("source_id", F.lit(source_id))
        .withColumn("ingest_ts", F.current_timestamp())
    )


def audit_row(job_name: str, layer_in: str, layer_out: str, rows_in: int, rows_out: int, watermark: str | None):
    return {
        "job_name": job_name,
        "layer_in": layer_in,
        "layer_out": layer_out,
        "rows_in": rows_in,
        "rows_out": rows_out,
        "watermark": watermark,
    }