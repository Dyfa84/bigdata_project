"""Step 4 – Independent verification of the gold result ``gold/yearly_counts``.

Each yearly count produced by the Spark pipeline is checked against two sources
that share no code with it:

1. **DuckDB**: recomputed directly from the *raw* bronze CSV with plain SQL
   (other engine, other logic: no silver step involved);
2. **USGS count API**: the official number of earthquakes returned by
   https://earthquake.usgs.gov/fdsnws/event/1/count for the same filters.

Usage
-----
    python src/verify.py                 # base = s3://$S3_BUCKET/bigdata_project (or ./data)
    python src/verify.py --base data     # local run
    python src/verify.py --offline       # skip the USGS API (no internet)

Output: <base>/verification/yearly_counts_check.csv. Exit code 1 if a check fails.
Note: the USGS catalogue is revised over time; the API is queried *now* while the
raw snapshot dates from the download, so a tiny drift would be reported, not hidden.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.request

import duckdb

from common import RAW_FILE_NAME, default_base, log, path, s3_endpoint_url

USGS_COUNT = ("https://earthquake.usgs.gov/fdsnws/event/1/count?format=geojson&eventtype=earthquake"
              "&starttime={y}-01-01&endtime={y1}-01-01&minmagnitude={m}")
MAGNITUDES = {"n_m5": 5, "n_m6": 6, "n_m7": 7}


def connect(base: str) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    if base.startswith("s3://"):
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute(
            "CREATE SECRET s3 (TYPE s3, KEY_ID ?, SECRET ?, SESSION_TOKEN ?, ENDPOINT ?, "
            "URL_STYLE 'path', REGION ?)",
            [os.environ.get("AWS_ACCESS_KEY_ID", ""), os.environ.get("AWS_SECRET_ACCESS_KEY", ""),
             os.environ.get("AWS_SESSION_TOKEN", ""), s3_endpoint_url().split("://", 1)[1],
             os.environ.get("AWS_DEFAULT_REGION", "us-east-1")],
        )
    return con


def usgs_count(year: int, mag: int) -> int:
    url = USGS_COUNT.format(y=year, y1=year + 1, m=mag)
    req = urllib.request.Request(url, headers={"User-Agent": "bigdata-project-pipeline/1.0"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        return int(json.load(resp)["count"])


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--base", default=default_base().replace("s3a://", "s3://", 1))
    ap.add_argument("--offline", action="store_true", help="do not query the USGS API")
    args = ap.parse_args()
    base = args.base.replace("s3a://", "s3://", 1)
    con = connect(base)

    gold_src = path(base, "gold", "yearly_counts", "*.parquet")
    raw_src = path(base, "bronze", "usgs", RAW_FILE_NAME)
    log(f"Gold  : {gold_src}")
    log(f"Raw   : {raw_src}")
    gold = con.execute(f"SELECT year, n_m5, n_m6, n_m7 FROM read_parquet('{gold_src}') ORDER BY year").fetchall()

    # Independent recomputation from the raw CSV: plain SQL, every column read as text.
    duck = con.execute(f"""
        SELECT CAST(substr(time, 1, 4) AS INTEGER) AS year,
               count(DISTINCT id)                                   AS n_m5,
               count(DISTINCT id) FILTER (WHERE CAST(mag AS DOUBLE) >= 6) AS n_m6,
               count(DISTINCT id) FILTER (WHERE CAST(mag AS DOUBLE) >= 7) AS n_m7
        FROM read_csv('{raw_src}', header = true, all_varchar = true)
        WHERE type = 'earthquake'
        GROUP BY 1 ORDER BY 1
    """).fetchall()
    duck_by_year = {r[0]: r[1:] for r in duck}

    rows, failures = [], 0
    for year, *gold_vals in gold:
        for i, (col, mag) in enumerate(MAGNITUDES.items()):
            g = gold_vals[i]
            d = duck_by_year.get(year, (None, None, None))[i]
            api = None if args.offline else usgs_count(year, mag)
            ok = g == d and (api is None or g == api)
            failures += not ok
            rows.append((year, col, g, d, api, "OK" if ok else "MISMATCH"))

    log(f"{'year':<5} {'metric':<6} {'gold':>6} {'duckdb':>7} {'usgs_api':>9}  status")
    for year, col, g, d, api, status in rows:
        log(f"{year:<5} {col:<6} {g:>6} {d!s:>7} {api!s:>9}  {status}")
    tot = {c: sum(r[2] for r in rows if r[1] == c) for c in MAGNITUDES}
    log(f"Totals 2015-2024 (gold): {tot}")

    out = path(base, "verification", "yearly_counts_check.csv")
    if not base.startswith("s3://"):
        os.makedirs(os.path.dirname(out), exist_ok=True)
    con.execute("CREATE TABLE check_result (year INT, metric TEXT, gold BIGINT, duckdb BIGINT, "
                "usgs_api BIGINT, status TEXT)")
    con.executemany("INSERT INTO check_result VALUES (?, ?, ?, ?, ?, ?)", rows)
    con.execute(f"COPY check_result TO '{out}' (HEADER, DELIMITER ',')")
    log(f"Written {out}")

    if failures:
        log(f"VERIFICATION FAILED: {failures}/{len(rows)} checks do not match")
        sys.exit(1)
    log(f"VERIFICATION PASSED: {len(rows)}/{len(rows)} checks match "
        f"(gold = DuckDB on raw{'' if args.offline else ' = USGS count API'})")


if __name__ == "__main__":
    main()
