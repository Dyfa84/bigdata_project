"""Same benchmark with the raw file repeated 100 times.

    python src/benchmark_x100.py duckdb     (or pandas, pyspark)
"""
import os
import resource
import sys

os.environ["OMP_NUM_THREADS"] = "1"
os.environ["OPENBLAS_NUM_THREADS"] = "1"

import benchmark as b

BIG_CSV = "/tmp/x100.csv"
engine = sys.argv[1]

with open(b.DEFAULT_CSV, "rb") as f:
    header = f.readline()
    rows = f.read()
with open(BIG_CSV, "wb") as f:
    f.write(header)
    for _ in range(100):
        f.write(rows)

if engine == "pyspark":
    spark = b.get_spark("x100")
    median, _ = b.timed(lambda: b.run_spark(spark, BIG_CSV), 3)
else:
    # 1 GB max, VS Code already uses half of the pod memory
    resource.setrlimit(resource.RLIMIT_DATA, (10**9, 10**9))
    run = b.run_pandas if engine == "pandas" else b.run_duckdb
    median, _ = b.timed(lambda: run(BIG_CSV), 3)

b.log(f"x100 {engine}: median {median:.2f} s")
