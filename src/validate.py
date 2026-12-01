"""Stage 2 - VALIDATE: parse, schema validation, range validation, de-duplication.

Valid rows -> CLEAN zone.  Invalid rows -> QUARANTINE zone with the reasons.
"""
import argparse
import datetime as dt

from pyspark.sql import Window
from pyspark.sql import functions as F

from common import CLEAN, QUARANTINE, RAW, get_spark
from lineage import record_lineage
from rules import COLUMNS, INT_COLS, NULL_TOKENS, RANGES

META_COLS = ["row_id", "source_file", "ingestion_ts", "batch_id", "batch_date"]
QUAR_COLS = ["raw_line", "error_reasons"] + META_COLS


def validate_dataframe(raw):
    """Returns (valid_df, invalid_df). Pure function -> unit-testable."""
    n = len(COLUMNS)
    df = (raw.withColumn("fields", F.split(F.trim("raw_line"), r"\s+"))
             .withColumn("field_count", F.size("fields")))
    errors = [F.when(F.col("field_count") != n, F.lit("SCHEMA_FIELD_COUNT"))]
    for i, c in enumerate(COLUMNS):
        tok = F.get(F.col("fields"), i)
        is_null_tok = tok.isNull() | tok.isin(*NULL_TOKENS)
        df = df.withColumn(c, F.when(is_null_tok, F.lit(None).cast("double")).otherwise(F.expr(f"try_cast(get(fields, {i}) as double)")))
        col, (lo, hi) = F.col(c), RANGES[c]
        errors += [
            F.when(~is_null_tok & col.isNull(), F.lit(f"TYPE_ERROR:{c}")),                       # schema/type
            F.when(is_null_tok & (F.col("field_count") == n), F.lit(f"NULL:{c}")),               # completeness
            F.when(col.isNotNull() & ((col < lo) | (col > hi)), F.lit(f"RANGE:{c}")),            # range
        ]
        if c in INT_COLS:
            errors.append(F.when(col.isNotNull() & (col != F.floor(col)), F.lit(f"TYPE_ERROR:{c}")))
    df = df.withColumn("error_reasons", F.array_compact(F.array(*errors)))

    ok = df.filter(F.size("error_reasons") == 0)
    bad = df.filter(F.size("error_reasons") > 0)

    w = Window.partitionBy("unit_id", "cycle").orderBy("row_id")
    ok = ok.withColumn("_rn", F.row_number().over(w))
    dups = ok.filter("_rn > 1").withColumn("error_reasons", F.array(F.lit("DUPLICATE_KEY")))
    ok = ok.filter("_rn = 1").drop("_rn")

    bad_all = (bad.select(*QUAR_COLS).unionByName(dups.select(*QUAR_COLS))
               .withColumn("error_reasons", F.concat_ws("|", "error_reasons")))
    for c in INT_COLS:
        ok = ok.withColumn(c, F.col(c).cast("int"))
    return ok.select(*COLUMNS, *META_COLS), bad_all


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-date", default=dt.date.today().isoformat())
    a = ap.parse_args()
    spark = get_spark("validate")

    raw = spark.read.parquet(str(RAW)).filter(F.col("batch_date") == a.batch_date)
    ok, bad = validate_dataframe(raw)
    ok.cache(); bad.cache()
    raw_n, ok_n, bad_n = raw.count(), ok.count(), bad.count()

    ok.write.mode("overwrite").partitionBy("batch_date").parquet(str(CLEAN))
    if bad_n:
        bad.write.mode("overwrite").partitionBy("batch_date").parquet(str(QUARANTINE))
    reasons = {r["r"].split(":")[0] + (":" + r["r"].split(":")[1] if ":" in r["r"] else ""): r["count"]
               for r in bad.select(F.explode(F.split("error_reasons", r"\|")).alias("r")).groupBy("r").count().collect()}
    record_lineage("validate", [RAW], [CLEAN, QUARANTINE],
                   {"rows_in": raw_n, "rows_clean": ok_n, "rows_quarantined": bad_n, "reasons": reasons}, a.batch_date)
    print(f"[validate] in={raw_n} clean={ok_n} quarantined={bad_n} reasons={reasons}")


if __name__ == "__main__":
    main()
