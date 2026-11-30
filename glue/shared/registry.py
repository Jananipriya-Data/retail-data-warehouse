import json
from typing import Any


def load_registry(spark, bucket: str, registry_key: str = "config/pipeline_registry.json") -> dict[str, Any]:
    path = f"s3://{bucket}/{registry_key}"
    raw = spark.sparkContext.hadoopConfiguration
    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jvm.java.net.URI(path),
        raw,
    )
    # Fallback: read via Spark for simplicity
    text = spark.sparkContext.textFile(path).collect()
    return json.loads("\n".join(text))


def get_source_config(registry: dict[str, Any], source_id: str) -> dict[str, Any]:
    for src in registry.get("sources", []):
        if src.get("source_id") == source_id and src.get("enabled", True):
            return src
    raise ValueError(f"source_id not found or disabled: {source_id}")