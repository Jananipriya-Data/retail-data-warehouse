"""Lightweight PySpark data-quality checks driven by rule dicts."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def rule_not_null(df: DataFrame, column: str) -> DataFrame:
    return df.filter(F.col(column).isNull())


def rule_unique_pk(df: DataFrame, pk_cols: list[str]) -> DataFrame:
    return (
        df.groupBy(*pk_cols)
        .count()
        .filter(F.col("count") > 1)
    )


def apply_row_count_min(df: DataFrame, minimum: int) -> None:
    if df.count() < minimum:
        raise ValueError(f"DQ failed: row count {df.count()} < minimum {minimum}")


def quarantine_bad_keys(df: DataFrame, bad: DataFrame, pk_cols: list[str]) -> DataFrame:
    if bad.isEmpty():
        return df
    join_cond = [df[c].eqNullSafe(bad[c]) for c in pk_cols]
    from functools import reduce

    cond = reduce(lambda a, b: a & b, join_cond)
    return df.join(bad.select(*pk_cols).dropDuplicates(pk_cols), cond, "left_anti")