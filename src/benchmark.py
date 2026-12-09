"""Benchmark: the same transformation as silver in pandas, DuckDB and PySpark.

Usage
-----
    python src/benchmark.py                                  # data/raw/usgs_eq_m5_2015_2024.csv, 5 runs
    python src/benchmark.py --csv <file> --runs 5

Transformation: keep type == 'earthquake', country = text after the last comma of
place, depth clamped to 0, then count events per country. Median time of N runs.
"""
from __future__ import annotations

import argparse
import statistics
import time

from common import get_spark, log

DEFAULT_CSV = "data/raw/usgs_eq_m5_2015_2024.csv"


def run_pandas(csv: str):
    import pandas as pd

    df = pd.read_csv(csv)
    df = df[df["type"] == "earthquake"].copy()
    df["country"] = df["place"].str.split(",").str[-1].str.strip()
    df["depth_km"] = df["depth"].clip(lower=0)
    return df.groupby("country").size().sort_values(ascending=False)


def run_duckdb(csv: str):
    import duckdb

    con = duckdb.connect()
    res = con.execute(
        """
        SELECT trim(regexp_extract(place, '([^,]*)$', 1)) AS country, count(*) AS n
        FROM (
            SELECT place, greatest(depth, 0) AS depth_km
            FROM read_csv_auto(?, header = true)
            WHERE type = 'earthquake'
        )
        GROUP BY country ORDER BY n DESC
        """,
        [csv],
    ).fetchall()
    con.close()
    return res


def run_spark(spark, csv: str):
    from pyspark.sql import functions as F

    df = spark.read.csv(csv, header=True, inferSchema=True)
    return (
        df.filter(F.col("type") == "earthquake")
        .withColumn("country", F.trim(F.regexp_extract("place", r"([^,]*)$", 1)))
        .withColumn("depth_km", F.greatest(F.col("depth"), F.lit(0.0)))
        .groupBy("country").count()
        .orderBy(F.desc("count"))
        .collect()
    )


def timed(fn, runs: int):
    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        res = fn()
        times.append(time.perf_counter() - t0)
    return statistics.median(times), res


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--csv", default=DEFAULT_CSV)
    ap.add_argument("--runs", type=int, default=5)
    args = ap.parse_args()

    log(f"Benchmark on {args.csv}, {args.runs} runs per engine")
    results = {}
    results["pandas"] = timed(lambda: run_pandas(args.csv), args.runs)
    results["duckdb"] = timed(lambda: run_duckdb(args.csv), args.runs)
    spark = get_spark("benchmark")
    run_spark(spark, args.csv)  # warm-up, the first Spark job also starts the JVM side
    results["pyspark"] = timed(lambda: run_spark(spark, args.csv), args.runs)
    spark.stop()

    n_pd = int(results["pandas"][1].sum())
    n_db = sum(n for _, n in results["duckdb"][1])
    n_sp = sum(r["count"] for r in results["pyspark"][1])
    n_countries = len(results["pandas"][1])
    log(f"Earthquakes counted: pandas={n_pd} duckdb={n_db} pyspark={n_sp} ({n_countries} countries)")

    log(f"{'engine':<10} | {'median (s)':>10}")
    log("-" * 25)
    for engine, (median, _) in results.items():
        log(f"{engine:<10} | {median:>10.3f}")


if __name__ == "__main__":
    main()
