
"""Stage 4 - DATA QUALITY: automated checks + JSON/Markdown quality report.
Exits with code 1 if any CRITICAL check fails (so Airflow stops before loading the warehouse).
"""

import argparse
import datetime as dt
import json
import sys

from pyspark.sql import functions as F

from common import CLEAN, CURATED, QUARANTINE, RAW, REPORTS, get_spark
from lineage import record_lineage
from rules import MAX_QUARANTINE_RATE, OP_COLS, RANGES, SENSOR_COLS


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-date", default=dt.date.today().isoformat())
    a = ap.parse_args()
    bd = a.batch_date

    spark = get_spark("quality")
    checks = []

    def add(name, layer, dimension, severity, passed, observed, threshold):
        checks.append({
            "check": name,
            "layer": layer,
            "dimension": dimension,
            "severity": severity,
            "passed": bool(passed),
            "observed": observed,
            "threshold": threshold
        })

    def batch_count(path):
        try:
            return (
                spark.read.parquet(str(path))
                .filter(F.col("batch_date") == bd)
                .count()
            )
        except Exception:
            return 0

    # --------------------------------------------------
    # 1. RAW, CLEAN AND QUARANTINE RECONCILIATION
    # --------------------------------------------------

    raw_n = batch_count(RAW)
    clean_n = batch_count(CLEAN)
    quar_n = batch_count(QUARANTINE)

    add(
        "row_count_reconciliation (raw = clean + quarantine)",
        "clean",
        "completeness",
        "critical",
        raw_n == clean_n + quar_n and raw_n > 0,
        f"{raw_n} vs {clean_n}+{quar_n}",
        "equal and > 0"
    )

    rate = quar_n / raw_n if raw_n else 1.0

    add(
        "quarantine_rate",
        "clean",
        "validity",
        "critical",
        rate <= MAX_QUARANTINE_RATE,
        round(rate, 5),
        f"<= {MAX_QUARANTINE_RATE}"
    )

    # --------------------------------------------------
    # 2. LOAD CURATED DATA
    # --------------------------------------------------

    fact = spark.read.parquet(
        str(CURATED / "fact_engine_cycle")
    ).cache()

    dim_engine = spark.read.parquet(
        str(CURATED / "dim_engine")
    )

    dim_date = spark.read.parquet(
        str(CURATED / "dim_date")
    )

    fact_n = fact.count()

    add(
        "curated_fact_not_empty",
        "curated",
        "completeness",
        "critical",
        fact_n > 0,
        fact_n,
        "> 0"
    )

    # --------------------------------------------------
    # 3. NULL AND SENSOR RANGE CHECKS
    # --------------------------------------------------

    cols = OP_COLS + SENSOR_COLS

    exprs = [
        F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}")
        for c in cols
    ]

    exprs += [
        F.sum(
            F.when(
                (F.col(c) < RANGES[c][0])
                | (F.col(c) > RANGES[c][1]),
                1
            ).otherwise(0)
        ).alias(f"oor_{c}")
        for c in cols
    ]

    row = fact.agg(*exprs).collect()[0].asDict()

    nulls = {
        c: row[f"null_{c}"]
        for c in cols
        if row[f"null_{c}"]
    }

    oor = {
        c: row[f"oor_{c}"]
        for c in cols
        if row[f"oor_{c}"]
    }

    add(
        "no_nulls_in_measures",
        "curated",
        "completeness",
        "critical",
        not nulls,
        nulls or 0,
        "0 nulls"
    )

    add(
        "values_within_valid_ranges",
        "curated",
        "validity",
        "critical",
        not oor,
        oor or 0,
        "0 out-of-range"
    )

    # --------------------------------------------------
    # 4. DUPLICATE CHECK
    # --------------------------------------------------

    dup = fact_n - fact.select("reading_id").distinct().count()

    add(
        "unique_reading_id",
        "curated",
        "uniqueness",
        "critical",
        dup == 0,
        dup,
        "0 duplicates"
    )

    # --------------------------------------------------
    # 5. FOREIGN KEY CHECKS
    # --------------------------------------------------

    engine_orphans = fact.join(
        dim_engine,
        "engine_key",
        "left_anti"
    ).count()

    add(
        "fk_engine_key_in_dim_engine",
        "curated",
        "integrity",
        "critical",
        engine_orphans == 0,
        engine_orphans,
        "0 orphans"
    )

    date_orphans = fact.join(
        dim_date,
        "date_key",
        "left_anti"
    ).count()

    add(
        "fk_date_key_in_dim_date",
        "curated",
        "integrity",
        "critical",
        date_orphans == 0,
        date_orphans,
        "0 orphans"
    )

    # --------------------------------------------------
       # --------------------------------------------------
    # 6. ROW-LEVEL RUL VALIDATION
    # --------------------------------------------------

    # RUL must equal total_cycles - cycle for every reading.
    rul_validation = (
        fact.alias("f")
        .join(
            dim_engine.select("engine_key", "total_cycles").alias("e"),
            F.col("f.engine_key") == F.col("e.engine_key"),
            "left"
        )
    )

    rul_violations = rul_validation.filter(
        F.col("f.rul").isNull()
        | F.col("e.total_cycles").isNull()
        | (F.col("f.rul") < 0)
        | (
            F.col("f.rul")
            != (F.col("e.total_cycles") - F.col("f.cycle"))
        )
    ).count()

    add(
        "rul_non_negative_and_matches_lifecycle",
        "curated",
        "consistency",
        "critical",
        rul_violations == 0,
        rul_violations,
        "0 row-level RUL violations"
    )
    
    # 7. QUARANTINE-AWARE CYCLE CONTINUITY CHECK

    # Generate all expected engine-cycle combinations.
    expected = (
        dim_engine
        .select("engine_key", "unit_id", "total_cycles")
        .select(
            "engine_key",
            F.explode(
                F.sequence(F.lit(1), F.col("total_cycles"))
            ).alias("cycle")
        )
    )

    # Accepted engine-cycle combinations.
    clean_keys = fact.select(
        "engine_key", "cycle"
    ).distinct()

    # Read rejected records from quarantine.
    # Read quarantine records across all historical batches.
    quarantine = spark.read.parquet(str(QUARANTINE))

    tokens = F.split(F.trim(F.col("raw_line")), r"\s+")

    quarantine_keys = (
        quarantine
        .withColumn("_unit_token", tokens.getItem(0))
        .withColumn("_cycle_token", tokens.getItem(1))
        .filter(
            F.col("_unit_token").rlike(r"^[0-9]+$") &
            F.col("_cycle_token").rlike(r"^[0-9]+$")
        )
        .withColumn("unit_id", F.col("_unit_token").cast("int"))
        .withColumn("cycle", F.col("_cycle_token").cast("int"))
        .join(
            dim_engine.select("unit_id", "engine_key"),
            on="unit_id",
            how="inner"
        )
        .select("engine_key", "cycle")
        .distinct()
    )

    # Identify missing cycles.
    missing = expected.join(
        clean_keys,
        ["engine_key", "cycle"],
        "left_anti"
    )

    # Missing cycles documented in quarantine.
    documented_gaps = missing.join(
        quarantine_keys,
        ["engine_key", "cycle"],
        "inner"
    )

    # Missing cycles not documented in quarantine.
    unexplained_gaps = missing.join(
        quarantine_keys,
        ["engine_key", "cycle"],
        "left_anti"
    )

    documented_count = documented_gaps.count()
    unexplained_count = unexplained_gaps.count()

    affected_engines = (
        unexplained_gaps
        .select("engine_key")
        .distinct()
        .count()
    )

    add(
        "cycle_continuity_per_engine",
        "curated",
        "consistency",
        "warning",
        unexplained_count == 0,
        (
            f"{documented_count} documented quarantined cycles; "
            f"{unexplained_count} unexplained missing cycles; "
            f"{affected_engines} affected engines"
        ),
        "0 unexplained missing cycles"
    )

    # --------------------------------------------------
    # 8. DATA FRESHNESS CHECK
    # --------------------------------------------------

    try:
        latest = (
            spark.read.parquet(str(CLEAN))
            .filter(F.col("batch_date") == bd)
            .agg(F.max("ingestion_ts"))
            .collect()[0][0]
        )

        age_h = (
            (dt.datetime.utcnow() - latest).total_seconds() / 3600
            if latest else None
        )

    except Exception:
        age_h = None

    add(
        "data_freshness_hours",
        "clean",
        "timeliness",
        "warning",
        age_h is not None and age_h <= 48,
        None if age_h is None else round(age_h, 2),
        "<= 48h"
    )

    # --------------------------------------------------
    # 9. SENSOR PROFILE
    # --------------------------------------------------

    prof = fact.agg(
        *[
            x
            for c in cols
            for x in (
                F.min(c).alias(f"{c}__min"),
                F.max(c).alias(f"{c}__max"),
                F.round(F.avg(c), 4).alias(f"{c}__mean"),
                F.round(F.stddev(c), 4).alias(f"{c}__std")
            )
        ]
    ).collect()[0].asDict()

    profile = {
        c: {
            k: prof[f"{c}__{k}"]
            for k in ("min", "max", "mean", "std")
        }
        for c in cols
    }

    # --------------------------------------------------
    # 10. QUALITY REPORT
    # --------------------------------------------------

    crit_fail = [
        c for c in checks
        if not c["passed"] and c["severity"] == "critical"
    ]

    warn_fail = [
        c for c in checks
        if not c["passed"] and c["severity"] == "warning"
    ]

    report = {
        "batch_id": bd,
        "generated_at": dt.datetime.utcnow().isoformat() + "Z",
        "status": (
            "FAILED"
            if crit_fail
            else (
                "PASSED_WITH_WARNINGS"
                if warn_fail
                else "PASSED"
            )
        ),
        "summary": {
            "raw_rows": raw_n,
            "clean_rows": clean_n,
            "quarantined_rows": quar_n,
            "curated_fact_rows": fact_n,
            "checks": len(checks),
            "critical_failures": len(crit_fail),
            "warnings": len(warn_fail)
        },
        "checks": checks,
        "profile": profile
    }

    # --------------------------------------------------
    # 11. SAVE JSON AND MARKDOWN REPORTS
    # --------------------------------------------------

    REPORTS.mkdir(parents=True, exist_ok=True)

    for name in (f"dq_report_{bd}", "dq_report_latest"):
        (
            REPORTS / f"{name}.json"
        ).write_text(
            json.dumps(report, indent=2, default=str)
        )

    md = [
        f"# Data Quality Report - batch {bd}",
        "",
        f"**Status: {report['status']}**",
        "",
        "| Metric | Value |",
        "|---|---|"
    ]

    md += [
        f"| {k} | {v} |"
        for k, v in report["summary"].items()
    ]

    md += [
        "",
        "## Checks",
        "",
        "| Result | Severity | Dimension | Check | Observed | Threshold |",
        "|---|---|---|---|---|---|"
    ]

    for c in checks:
        md.append(
            f"| {'PASS' if c['passed'] else 'FAIL'} "
            f"| {c['severity']} "
            f"| {c['dimension']} "
            f"| {c['check']} "
            f"| {c['observed']} "
            f"| {c['threshold']} |"
        )

    md += [
        "",
        "## Sensor profile (curated fact)",
        "",
        "| Column | min | max | mean | std |",
        "|---|---|---|---|---|"
    ]

    md += [
        f"| {c} | {p['min']} | {p['max']} | "
        f"{p['mean']} | {p['std']} |"
        for c, p in profile.items()
    ]

    (
        REPORTS / f"dq_report_{bd}.md"
    ).write_text("\n".join(md) + "\n")

    # --------------------------------------------------
    # 12. RECORD LINEAGE
    # --------------------------------------------------

    record_lineage(
        "quality_checks",
        [CURATED],
        [REPORTS / f"dq_report_{bd}.json"],
        report["summary"] | {"status": report["status"]},
        bd
    )

    print(
        f"[quality] {report['status']} - "
        f"{len(checks)} checks, "
        f"{len(crit_fail)} critical failures, "
        f"{len(warn_fail)} warnings"
    )

    if crit_fail:
        for c in crit_fail:
            print(
                "  CRITICAL FAIL:",
                c["check"],
                c["observed"]
            )

        sys.exit(1)


if __name__ == "__main__":
    main()
