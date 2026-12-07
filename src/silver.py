"""Step 2 – Silver: clean, type and normalize the raw USGS catalogue with PySpark.

Usage
-----
    python src/silver.py                       # base = s3a://$S3_BUCKET/bigdata_project (or ./data)
    python src/silver.py --base data           # local run on data/bronze/...

Input : <base>/bronze/usgs/usgs_eq_m5_2015_2024.csv
Output: <base>/silver/earthquakes/     (Parquet, partitioned by year, overwrite = restartable)
        <base>/silver/quality_report/  (CSV: quality check, affected rows, action, example)
"""
from __future__ import annotations

import argparse
from itertools import chain

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

import region_rules as rr
from common import RAW_FILE_NAME, default_base, get_spark, log, path
from quality import quality_report

RAW_SCHEMA = T.StructType(
    [T.StructField(c, T.StringType()) for c in ["time"]]
    + [T.StructField(c, T.DoubleType()) for c in
       ["latitude", "longitude", "depth", "mag"]]
    + [T.StructField("magType", T.StringType())]
    + [T.StructField(c, T.DoubleType()) for c in ["nst", "gap", "dmin", "rms"]]
    + [T.StructField(c, T.StringType()) for c in ["net", "id", "updated", "place", "type"]]
    + [T.StructField(c, T.DoubleType()) for c in
       ["horizontalError", "depthError", "magError", "magNst"]]
    + [T.StructField(c, T.StringType()) for c in ["status", "locationSource", "magSource"]]
)


def spark_map(d: dict):
    """Python dict -> Spark map literal (native expression, no Python UDF)."""
    return F.create_map(*[F.lit(x) for x in chain.from_iterable(d.items())])


def read_raw(spark, base: str) -> DataFrame:
    src = path(base, "bronze", "usgs", RAW_FILE_NAME)
    log(f"Reading {src}")
    return spark.read.csv(src, header=True, schema=RAW_SCHEMA, encoding="UTF-8",
                          quote='"', escape='"', mode="PERMISSIVE")


def parse(df: DataFrame) -> DataFrame:
    """Typing + derived columns, before any row is removed (used by the quality report)."""
    has_comma = F.col("place").contains(", ")
    raw_region = F.when(has_comma, F.regexp_extract("place", r"^.*, (.*)$", 1))
    region_base = F.trim(F.regexp_replace(F.coalesce(raw_region, F.col("place")), rr.SUFFIX_REGEX, ""))
    region = F.coalesce(spark_map(rr.REGION_ALIASES)[region_base], region_base)
    country = F.when(has_comma, F.coalesce(spark_map(rr.REGION_TO_COUNTRY)[region], region)).otherwise(
        F.coalesce(spark_map(rr.NO_COMMA_TO_COUNTRY)[region_base], F.lit(rr.OCEANIC)))
    mag_type = F.lower(F.col("magType"))
    return (
        df.withColumn("event_time_utc", F.to_timestamp("time"))
        .withColumn("updated_utc", F.to_timestamp("updated"))
        .withColumn("raw_region", raw_region)
        .withColumn("region", region)
        .withColumn("country", country)
        .withColumn("is_oceanic", F.col("country") == rr.OCEANIC)
        .withColumn("mag_family",
                    F.when(mag_type.startswith("mw"), "Mw (moment)")
                    .when(mag_type == "mb", "mb (body wave)")
                    .when(mag_type.startswith("ml"), "ML (local)")
                    .otherwise("other"))
        .withColumn("flag_negative_depth", F.col("depth") < 0)
        .withColumn("flag_place_encoding_loss", F.col("place").rlike("[?\uFFFD]"))
    )


def clean(df: DataFrame) -> DataFrame:
    latest = Window.partitionBy("id").orderBy(F.col("updated_utc").desc_nulls_last())
    valid = (
        F.col("event_time_utc").isNotNull() & F.col("mag").between(5, 10)
        & F.col("latitude").between(-90, 90) & F.col("longitude").between(-180, 180)
        & F.col("depth").isNotNull() & F.col("id").isNotNull()
    )
    depth_km = F.greatest(F.col("depth"), F.lit(0.0))
    return (
        df.filter(F.col("type") == "earthquake")          # drop explosions / eruptions
        .withColumn("_rn", F.row_number().over(latest))
        .filter(F.col("_rn") == 1).drop("_rn")            # one row per event id
        .filter(valid)
        .withColumn("depth_km", depth_km)                 # negative depths clamped to 0
        .withColumn("depth_class",
                    F.when(depth_km < 70, "shallow (<70 km)")
                    .when(depth_km < 300, "intermediate (70-300 km)")
                    .otherwise("deep (>=300 km)"))
        .withColumn("year", F.year("event_time_utc"))
        .withColumn("month", F.month("event_time_utc"))
        .select(
            F.col("id").alias("event_id"), "event_time_utc", "year", "month",
            "latitude", "longitude", "depth_km", "depth_class",
            "mag", F.col("magType").alias("mag_type"), "mag_family",
            F.col("magError").alias("mag_error"),
            "place", "region", "country", "is_oceanic",
            "flag_negative_depth", "flag_place_encoding_loss",
            "net", "status", "updated_utc",
        )
    )


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--base", default=default_base())
    args = ap.parse_args()

    spark = get_spark("silver-earthquakes")
    raw = read_raw(spark, args.base).cache()
    log(f"Raw rows: {raw.count()}")
    parsed = parse(raw).cache()
    silver = clean(parsed).cache()
    n_silver = silver.count()
    log(f"Silver rows: {n_silver}")

    out = path(args.base, "silver", "earthquakes")
    silver.repartition("year").write.mode("overwrite").partitionBy("year").parquet(out)
    log(f"Written {out}")

    rows = quality_report(parsed, n_silver)
    log("Data quality report (check | affected rows | action | example):")
    for check, n, action, example in rows:
        log(f"  {check:<50} | {n:>6} | {action} | {example}")
    report = spark.createDataFrame(rows, "check string, affected_rows long, action string, example string")
    qr_out = path(args.base, "silver", "quality_report")
    report.coalesce(1).write.mode("overwrite").option("header", True).csv(qr_out)
    log(f"Written {qr_out}")
    silver.groupBy("country").count().orderBy(F.desc("count")).show(10, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
