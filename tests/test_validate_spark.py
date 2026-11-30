import shutil
import pytest

pytest.importorskip("pyspark")
if not shutil.which("java"):
    pytest.skip("Java not available", allow_module_level=True)

from pyspark.sql import SparkSession
from validate import validate_dataframe


def test_validation_splits_good_and_bad_rows():
    spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    good = "1 1 0.0 0.0 100.0 " + " ".join(["518.67","641.8","1589.7","1400.6","14.62","21.6","554.3","2388.1","9046",
            "1.3","47.4","521.6","2388.1","8138","8.44","0.03","393","2388","100","39.0","23.4"])
    rows = [
        (good, 0), (good, 1),                                   # duplicate key
        (good.replace("1589.7", "99999"), 2),                    # range
        (good.replace("641.8", "NA"), 3),                        # null
        (good.rsplit(" ", 3)[0], 4),                             # field count
        (good.replace("641.8", "abc"), 5),                       # type error
    ]
    # make the non-duplicate bad rows distinct keys
    rows = [(r.replace("1 1 ", f"1 {i+1} ", 1) if i >= 2 else r, i) for r, i in rows]
    df = spark.createDataFrame(rows, "raw_line string, row_id long").selectExpr(
        "raw_line", "row_id", "'f' as source_file", "current_timestamp() as ingestion_ts",
        "'b' as batch_id", "'2026-01-01' as batch_date")
    ok, bad = validate_dataframe(df)
    assert ok.count() == 1
    assert bad.count() == 5
    reasons = " ".join(r[0] for r in bad.select("error_reasons").collect())
    for tag in ("DUPLICATE_KEY", "RANGE:sensor_3", "NULL:sensor_2", "SCHEMA_FIELD_COUNT", "TYPE_ERROR:sensor_2"):
        assert tag in reasons
