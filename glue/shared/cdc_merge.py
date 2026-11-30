from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


def _payload_json_col(df: DataFrame):
    after_type = next(f.dataType for f in df.schema.fields if f.name == "after_row")
    if isinstance(after_type, StringType):
        return F.coalesce(F.col("after_row"), F.col("before_row"))
    return F.coalesce(F.to_json(F.col("after_row")), F.to_json(F.col("before_row")))


def explode_cdc_to_rows(df: DataFrame) -> DataFrame:
    """Normalize bronze CDC envelope to current-state columns."""
    json_col = _payload_json_col(df)
    sample = (
        df.filter(json_col.isNotNull())
        .select(json_col.alias("_payload_json"))
        .limit(1)
        .collect()
    )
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


def dedupe_events(df: DataFrame, pk_cols: list[str]) -> DataFrame:
    from pyspark.sql.window import Window

    partition = [F.col(c) for c in pk_cols]
    w = Window.partitionBy(*partition).orderBy(F.col("event_ts").desc(), F.col("event_seq").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")