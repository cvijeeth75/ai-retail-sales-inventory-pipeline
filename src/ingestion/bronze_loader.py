"""Bronze layer: load raw source files into Spark DataFrames as-is."""
from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, SparkSession


def _read(spark: SparkSession, source: dict[str, Any]) -> DataFrame:
    stype = source["type"].lower()
    path = source["path"]
    if stype == "csv":
        return (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .csv(path)
        )
    if stype == "parquet":
        return spark.read.parquet(path)
    if stype == "json":
        return spark.read.json(path)
    raise ValueError(f"Unsupported source type: {stype}")


def load_bronze(
    spark: SparkSession, sources: dict[str, dict[str, Any]]
) -> dict[str, DataFrame]:
    """Return {entity_name: DataFrame} for each configured source."""
    return {name: _read(spark, cfg) for name, cfg in sources.items()}
