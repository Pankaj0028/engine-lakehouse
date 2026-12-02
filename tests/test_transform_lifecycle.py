
import shutil

import pytest

pytest.importorskip("pyspark")

if not shutil.which("java"):
    pytest.skip("Java not available", allow_module_level=True)

from pyspark.sql import SparkSession

import transform


def test_lifecycle_includes_cycle_with_invalid_sensor():
    spark = (
        SparkSession.builder
        .master("local[1]")
        .appName("test-engine-lifecycle")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    try:
        raw = spark.createDataFrame(
            [
                ("21 146 valid_sensor_values",),
                ("21 147 NA invalid_sensor_value",),
                ("22 5 valid_sensor_values",),
                ("0 200 invalid_engine_id",),
                ("21 0 invalid_cycle",),
                ("abc 300 invalid_engine_id",),
            ],
            ["raw_line"],
        )

        result = transform.extract_lifecycle_metadata(raw)

        actual = {
            row["unit_id"]: row["total_cycles"]
            for row in result.collect()
        }

        assert actual == {21: 147, 22: 5}

    finally:
        spark.stop()
