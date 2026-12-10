# Big Data project – Gr09 – Worldwide M5+ earthquakes (2015–2024)

## Authors
- FARES Fady
- WILSON Benjamin

## Prerequisites
- An account on the course Onyxia (https://onyxia.adm.adaltas.cloud) and a **vscode-pyspark** service (v3.2.10: Python 3.14, Spark 4.3 with `hadoop-aws`, DuckDB, Java 21, `aws` CLI, `kubectl`).
- `pip install -r requirements.txt` (adds boto3, pinned to the botocore version of the image).
- Valid S3 credentials in the terminal (they expire, see Reproduction step 0).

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
Endpoint `https://s3.seaweedfs.adm.adaltas.cloud`, bucket `s3://user-f-fares-ece/` (personal bucket, `$LAB_BUCKET_NAME`), project prefix `bigdata_project/`.
| Layer | Path |
|---|---|
| Raw (bronze) | `bigdata_project/bronze/usgs/usgs_eq_m5_2015_2024.csv` + `manifest.json` |
| Processed (silver) | `bigdata_project/silver/earthquakes/` (Parquet, partitioned by `year`), `bigdata_project/silver/quality_report/` |
| Final (gold) | `bigdata_project/gold/yearly_counts/`, `bigdata_project/gold/country_summary/`, `bigdata_project/gold/depth_class/` |
| Verification | `bigdata_project/verification/yearly_counts_check.csv` |

## Reproduction
In a terminal of the vscode-pyspark service:
```bash
# 0. refresh S3 credentials: paste the block from Onyxia > My account > Storage, then
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
export AWS_ACCESS_KEY_ID=$(aws configure get aws_access_key_id) AWS_SECRET_ACCESS_KEY=$(aws configure get aws_secret_access_key) \
       AWS_SESSION_TOKEN=$(aws configure get aws_session_token) S3_BUCKET=$LAB_BUCKET_NAME
git clone https://github.com/Dyfa84/bigdata_project.git && cd bigdata_project
pip install -r requirements.txt
python src/ingest.py          # 1. bronze: upload the raw snapshot (add --source usgs to re-download)
python src/silver.py          # 2. silver: clean + quality report (PySpark)
python src/gold.py            # 3. gold: final tables (PySpark)
python src/verify.py          # 4. check gold against DuckDB on raw + USGS count API (exit 1 if mismatch)
aws s3 ls --recursive s3://$S3_BUCKET/bigdata_project/
```
To run steps 1 to 3 as a Kubernetes job, follow the commands at the top of `k8s/pipeline-job.yaml`.
Spark runs in `local[2]` with 512 MB of driver memory (the pod is limited to 2 GB, override with `SPARK_MASTER` / `SPARK_DRIVER_MEMORY`).
Local run without S3: `python src/ingest.py --no-upload` then `python src/silver.py --base data`.
**Restart:** every step overwrites its own output (`mode("overwrite")`, same S3 keys), so a failed step is simply re-run; steps only depend on the previous layer on S3.
