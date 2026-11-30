"""Paths and Spark session shared by every pipeline stage."""
import os
from pathlib import Path

BASE_DIR = Path(os.getenv("PROJECT_DIR", Path(__file__).resolve().parents[1]))
DATA_DIR = Path(os.getenv("DATA_DIR", BASE_DIR / "data"))
LANDING = DATA_DIR / "landing"
LAKE = DATA_DIR / "lake"
RAW = LAKE / "raw" / "engine_sensor"
CLEAN = LAKE / "clean" / "engine_readings"
QUARANTINE = LAKE / "quarantine" / "engine_readings"
CURATED = LAKE / "curated"
REPORTS = LAKE / "reports"
META = LAKE / "_metadata"
DOCS_DIR = BASE_DIR / "docs"
SQL_DIR = BASE_DIR / "sql"


def get_spark(app_name: str):
    from pyspark.sql import SparkSession  # lazy: lineage/load stages don't need Spark
    return (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
