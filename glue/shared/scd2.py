from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_scd2_snapshot(current: DataFrame, incoming: DataFrame, nk: str, track_cols: list[str]) -> DataFrame:
    """Close changed NK rows and append new versions (simplified batch SCD2)."""
    hash_expr = F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in track_cols]), 256)
    inc = incoming.withColumn("hash_diff", hash_expr).withColumn("is_current", F.lit(True))
    cur = current.filter(F.col("is_current") == True)  # noqa: E712

    joined = inc.alias("i").join(cur.alias("c"), nk, "inner").filter(F.col("c.hash_diff") != F.col("i.hash_diff"))
    closed = joined.select(
        F.col(f"c.{nk}").alias(nk),
        *[F.col(f"c.{c}").alias(c) for c in track_cols],
        F.col("c.valid_from"),
        F.current_timestamp().alias("valid_to"),
        F.lit(False).alias("is_current"),
        F.col("c.hash_diff"),
        F.col("c.record_src"),
        F.col("c.run_id"),
    )

    new_versions = joined.select(
        F.col(f"i.{nk}").alias(nk),
        *[F.col(f"i.{c}").alias(c) for c in track_cols],
        F.current_timestamp().alias("valid_from"),
        F.lit(None).cast("timestamp").alias("valid_to"),
        F.lit(True).alias("is_current"),
        F.col("i.hash_diff"),
        F.col("i.source_id").alias("record_src"),
        F.col("i.run_id"),
    )

    unchanged = cur.join(inc.select(nk), nk, "left_anti")
    history = current.filter(F.col("is_current") == False)  # noqa: E712
    return unchanged.unionByName(closed, allowMissingColumns=True).unionByName(new_versions, allowMissingColumns=True).unionByName(
        history, allowMissingColumns=True
    )