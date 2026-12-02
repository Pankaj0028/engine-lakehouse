"""Stage 3 - TRANSFORM: build the curated zone (star schema + features + aggregates)."""

import argparse
import datetime as dt

from pyspark.sql import Window
from pyspark.sql import functions as F

from common import CLEAN, CURATED, RAW, get_spark
from lineage import record_lineage
from rules import (AGG_AVG_COLS, FACT_COLUMNS, FEATURE_SENSORS, OP_COLS, RANGES, RUL_CAP, SENSOR_COLS,
                   SENSOR_META)

def extract_lifecycle_metadata(raw):
    """Extract engine lifecycle from raw records, even if sensor values are invalid."""
    tokens = F.split(F.trim(F.col("raw_line")), r"\s+")

    lifecycle = (
        raw
        .select(
            tokens.getItem(0).alias("_unit_id_token"),
            tokens.getItem(1).alias("_cycle_token")
        )
        .filter(
            F.col("_unit_id_token").rlike(r"^[0-9]+$") &
            F.col("_cycle_token").rlike(r"^[0-9]+$")
        )
        .withColumn("unit_id", F.col("_unit_id_token").cast("int"))
        .withColumn("cycle", F.col("_cycle_token").cast("int"))
        .filter(
            F.col("unit_id").between(*RANGES["unit_id"]) &
            F.col("cycle").between(*RANGES["cycle"])
        )
    )

    return (
        lifecycle
        .groupBy("unit_id")
        .agg(F.max("cycle").alias("total_cycles"))
    )



def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-date", default=dt.date.today().isoformat())
    a = ap.parse_args()
    spark = get_spark("transform")

    # Extract the true engine lifecycle from raw records.
    # Sensor-invalid records still contribute valid engine IDs and cycles.
    raw = spark.read.parquet(str(RAW))
    lifecycle = extract_lifecycle_metadata(raw)

    clean = spark.read.parquet(str(CLEAN))
    # keep the latest version of each (unit_id, cycle) across batches -> idempotent / handles re-delivery
    w = Window.partitionBy("unit_id", "cycle").orderBy(F.col("batch_date").desc(), F.col("row_id").desc())
    df = clean.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

    # Join the raw lifecycle maximum to each clean engine reading.
    df = df.join(lifecycle, on="unit_id", how="inner")

    df = (df.withColumn("max_cycle", F.col("total_cycles"))
            .withColumn("rul", (F.col("max_cycle") - F.col("cycle")).cast("int"))
            .withColumn("cycle_pct", F.round(F.col("cycle") / F.col("max_cycle"), 4))
            .withColumn("life_stage", F.when(F.col("cycle_pct") < 0.5, "healthy")
                        .when(F.col("cycle_pct") < 0.8, "degrading")
                        .when(F.col("cycle_pct") < 0.95, "warning").otherwise("critical"))
            .withColumn("reading_id", F.col("unit_id").cast("long") * 10000 + F.col("cycle"))).cache()


    # ---- dimensions
    dim_engine = (
        lifecycle.join(
            df.groupBy("unit_id").agg(
                F.min("batch_date").alias("first_batch_date"),
                F.max("batch_date").alias("last_batch_date")
            ),
            on="unit_id",
            how="inner"
        )
        .withColumn(
            "engine_key",
            F.row_number().over(Window.orderBy("unit_id"))
        )
        .select(
            "engine_key",
            "unit_id",
            "total_cycles",
            "first_batch_date",
            "last_batch_date"
        )
    )

    dim_date = (df.select("batch_date").distinct().withColumn("full_date", F.to_date("batch_date"))
                .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
                .withColumn("year", F.year("full_date")).withColumn("month", F.month("full_date"))
                .withColumn("day", F.dayofmonth("full_date")).withColumn("day_of_week", F.dayofweek("full_date"))
                .withColumn("is_weekend", F.dayofweek("full_date").isin(1, 7))
                .select("date_key", "full_date", "year", "month", "day", "day_of_week", "is_weekend"))
    dim_sensor = spark.createDataFrame(
        [(i, i, f"sensor_{i}", sym, desc, unit) for i, sym, desc, unit in SENSOR_META],
        "sensor_key int, sensor_id int, sensor_name string, symbol string, description string, unit string")

    # ---- fact
    fact = (df.join(dim_engine.select("unit_id", "engine_key"), "unit_id")
              .withColumn("date_key", F.date_format(F.to_date("batch_date"), "yyyyMMdd").cast("int"))
              .select(*FACT_COLUMNS))

    # ---- ML feature table
    wr = Window.partitionBy("unit_id").orderBy("cycle").rowsBetween(-4, 0)
    feat = df
    roll_cols = []
    for s in FEATURE_SENSORS:
        feat = feat.withColumn(f"sensor_{s}_roll5", F.round(F.avg(f"sensor_{s}").over(wr), 4))
        roll_cols.append(f"sensor_{s}_roll5")
    feat = (feat.withColumn("rul_capped", F.least(F.col("rul"), F.lit(RUL_CAP)))
                .select("reading_id", "unit_id", "cycle", *OP_COLS, *[f"sensor_{s}" for s in FEATURE_SENSORS],
                        *roll_cols, "rul", "rul_capped"))


    # ---- per-engine aggregate
    avg_src = OP_COLS + [f"sensor_{s}" for s in FEATURE_SENSORS]

    agg = (
        df.groupBy("unit_id").agg(
            *[
                F.round(F.avg(c), 4).alias(f"avg_{c}")
                for c in avg_src
            ],
            F.max("batch_date").alias("last_batch_date")
        )
        .join(
            dim_engine.select("unit_id", "engine_key", "total_cycles"),
            on="unit_id",
            how="inner"
        )
        .select(
            "engine_key",
            "total_cycles",
            *AGG_AVG_COLS,
            "last_batch_date"
        )
    )

    outputs = {"fact_engine_cycle": fact, "dim_engine": dim_engine, "dim_date": dim_date,
               "dim_sensor": dim_sensor, "ml_features_engine_cycle": feat, "agg_engine_summary": agg}
    counts = {}
    for name, d in outputs.items():
        d.write.mode("overwrite").parquet(str(CURATED / name))
        counts[name] = spark.read.parquet(str(CURATED / name)).count()
    record_lineage("transform", [CLEAN, RAW], [CURATED / n for n in outputs], counts, a.batch_date)
    print("[transform]", counts)


if __name__ == "__main__":
    main()
