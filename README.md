# Big Data project – Gr123 – Worldwide M5+ earthquakes (2015–2024)

## Authors
- FARES Fady
- WILSON Benjamin

## Prerequisites
- An Onyxia account (SSP Cloud) and a **Jupyter-pyspark** service (Python ≥ 3.10, Spark ≥ 3.5, Java 17), which provides the `AWS_*` S3 credentials as environment variables.
- `pip install -r requirements.txt` (boto3, duckdb, pandas, pyarrow; pyspark is already in the service).
- Optional: `kubectl` access to your Onyxia namespace to run the pipeline as a Kubernetes Job (`k8s/`).

## Dataset
| | |
|---|---|
| Name | USGS ComCat earthquake catalogue: all events with magnitude ≥ 5, 2015-01-01 → 2024-12-31 |
| URL | https://earthquake.usgs.gov/fdsnws/event/1/query?format=csv&starttime=2015-01-01&endtime=2025-01-01&minmagnitude=5&orderby=time-asc |
| License | Public domain (U.S. Geological Survey) |
| Download date | 2026-12-07 (snapshot in `data/raw/`, sha256 in `data/raw/manifest.json`) |
| Size | 3,120,434 bytes (3.1 MB), 17,003 rows × 22 columns |

## Problem statement
Between 2015 and 2024, which countries and oceanic zones concentrate the world's M ≥ 5 earthquakes, and what share of them are shallow (< 70 km deep, the most damaging)?
Is the yearly number of M ≥ 5 earthquakes stable over the decade?
Results are checked against the official counts returned by the USGS `count` API.

## S3 paths
Bucket: `s3://<ONYXIA_USER>/` (your Onyxia username), project prefix `bigdata_project/`.
| Layer | Path |
|---|---|
| Raw (bronze) | `bigdata_project/bronze/usgs/usgs_eq_m5_2015_2024.csv` + `manifest.json` |
| Processed (silver) | `bigdata_project/silver/earthquakes/` (Parquet, partitioned by `year`), `bigdata_project/silver/quality_report/` |
| Final (gold) | `bigdata_project/gold/yearly_counts/`, `bigdata_project/gold/country_summary/`, `bigdata_project/gold/depth_class/` |

## Reproduction
In a terminal of the Onyxia Jupyter-pyspark service:
```bash
git clone https://github.com/Dyfa84/bigdata_project.git && cd bigdata_project
pip install -r requirements.txt
export S3_BUCKET=<ONYXIA_USER>
python src/ingest.py          # 1. bronze: upload the raw snapshot (add --source usgs to re-download)
python src/silver.py          # 2. silver: clean + quality report (PySpark)
python src/gold.py            # 3. gold: final tables (PySpark)
```
Local run without S3: `python src/ingest.py --no-upload` then `python src/silver.py --base data`.
**Restart:** every step overwrites its own output (`mode("overwrite")`, same S3 keys), so a failed step is simply re-run; steps only depend on the previous layer on S3.
