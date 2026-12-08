"""Step 3 - Gold: final aggregated tables from the silver earthquakes with PySpark.

Usage
-----
    python src/gold.py                 # base = s3a://$S3_BUCKET/bigdata_project (or ./data)
    python src/gold.py --base data     # local run on data/silver/...

Input : <base>/silver/earthquakes/
Output: <base>/gold/yearly_counts/    (events per year: M5+, M6+, M7+, shallow share)
        <base>/gold/country_summary/  (events, shallow share, magnitudes per country)
        <base>/gold/depth_class/      (events and mean magnitude per depth class)
All outputs are Parquet in overwrite mode, so the step can simply be re-run.
"""
from __future__ import annotations

import argparse

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common import default_base, get_spark, log, path


def count_if(condition):
    """Number of rows matching a condition."""
    return F.sum(F.when(condition, 1).otherwise(0))


def is_shallow():
    return F.col("depth_class").startswith("shallow")


def yearly_counts(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("year")
        .agg(
            F.count(F.lit(1)).alias("n_m5"),
            count_if(F.col("mag") >= 6).alias("n_m6"),
            count_if(F.col("mag") >= 7).alias("n_m7"),
            count_if(is_shallow()).alias("n_shallow"),
        )
        .withColumn("share_shallow", F.round(F.col("n_shallow") / F.col("n_m5"), 4))
        .orderBy("year")
    )


def country_summary(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("country")
        .agg(
            F.count(F.lit(1)).alias("n_events"),
            count_if(is_shallow()).alias("n_shallow"),
            F.round(F.avg("mag"), 2).alias("mean_mag"),
            F.max("mag").alias("max_mag"),
            F.min("event_time_utc").alias("first_event"),
            F.max("event_time_utc").alias("last_event"),
        )
        .withColumn("share_shallow", F.round(F.col("n_shallow") / F.col("n_events"), 4))
        .select("country", "n_events", "n_shallow", "share_shallow",
                "mean_mag", "max_mag", "first_event", "last_event")
        .orderBy(F.desc("n_events"), "country")
    )


def depth_class(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("depth_class")
        .agg(F.count(F.lit(1)).alias("n_events"), F.round(F.avg("mag"), 2).alias("mean_mag"))
        .orderBy(F.desc("n_events"))
    )


def write_table(df: DataFrame, base: str, name: str) -> None:
    out = path(base, "gold", name)
    df.coalesce(1).write.mode("overwrite").parquet(out)
    log(f"Written {out} ({df.count()} rows)")
    df.show(10, truncate=False)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--base", default=default_base())
    args = ap.parse_args()

    spark = get_spark("gold-earthquakes")
    src = path(args.base, "silver", "earthquakes")
    log(f"Reading {src}")
    silver = spark.read.parquet(src).cache()
    log(f"Silver rows: {silver.count()}")

    write_table(yearly_counts(silver), args.base, "yearly_counts")
    write_table(country_summary(silver), args.base, "country_summary")
    write_table(depth_class(silver), args.base, "depth_class")
    spark.stop()


if __name__ == "__main__":
    main()
