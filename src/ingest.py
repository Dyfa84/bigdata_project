"""Step 1 – Bronze: get the raw USGS catalogue and store it unchanged on S3.

Usage
-----
    python src/ingest.py                    # use the committed snapshot data/raw/... and upload it
    python src/ingest.py --source usgs      # re-download from the USGS API first (overwrites snapshot)
    python src/ingest.py --no-upload        # local run: copy to data/bronze/ instead of S3

The upload is idempotent: re-running the script overwrites the same S3 keys,
so a failed run can simply be restarted.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import os
import shutil
import sys
import urllib.request

from common import PROJECT_PREFIX, RAW_FILE_NAME, log, s3_endpoint_url

USGS_QUERY = (
    "https://earthquake.usgs.gov/fdsnws/event/1/query"
    "?format=csv&starttime=2015-01-01&endtime=2025-01-01&minmagnitude=5&orderby=time-asc"
)
EXPECTED_HEADER = [
    "time", "latitude", "longitude", "depth", "mag", "magType", "nst", "gap", "dmin", "rms",
    "net", "id", "updated", "place", "type", "horizontalError", "depthError", "magError",
    "magNst", "status", "locationSource", "magSource",
]
MIN_BYTES, MAX_BYTES = 1_000_000, 5_000_000  # project rule: 1 Mo <= raw size <= 5 Mo

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SNAPSHOT = os.path.join(REPO_ROOT, "data", "raw", RAW_FILE_NAME)
MANIFEST = os.path.join(REPO_ROOT, "data", "raw", "manifest.json")


def download(url: str, dest: str) -> None:
    log(f"Downloading {url}")
    req = urllib.request.Request(url, headers={"User-Agent": "bigdata-project-pipeline/1.0"})
    with urllib.request.urlopen(req, timeout=120) as resp, open(dest, "wb") as out:
        out.write(resp.read())
    log(f"Saved to {dest}")


def describe(file_path: str) -> dict:
    with open(file_path, "rb") as fh:
        raw = fh.read()
    with open(file_path, encoding="utf-8", newline="") as fh:
        reader = csv.reader(fh)
        header = next(reader)
        n_rows = sum(1 for _ in reader)
    if header != EXPECTED_HEADER:
        sys.exit(f"Unexpected header: {header}")
    return {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(), "rows": n_rows,
            "columns": len(header)}


def upload(local_files: dict[str, str], bucket: str) -> None:
    import boto3  # imported here so that --no-upload works without boto3

    s3 = boto3.client(
        "s3",
        endpoint_url=s3_endpoint_url(),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
        aws_session_token=os.environ.get("AWS_SESSION_TOKEN"),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    )
    for key, local in local_files.items():
        s3.upload_file(local, bucket, key)
        head = s3.head_object(Bucket=bucket, Key=key)
        log(f"Uploaded s3://{bucket}/{key} ({head['ContentLength']} bytes)")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", choices=["snapshot", "usgs"], default="snapshot")
    ap.add_argument("--no-upload", action="store_true")
    args = ap.parse_args()

    os.makedirs(os.path.dirname(SNAPSHOT), exist_ok=True)
    if args.source == "usgs" or not os.path.exists(SNAPSHOT):
        download(USGS_QUERY, SNAPSHOT)
        manifest = {"source_url": USGS_QUERY,
                    "downloaded_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                    "license": "Public domain (U.S. Geological Survey)"}
    else:
        with open(MANIFEST, encoding="utf-8") as fh:
            manifest = json.load(fh)

    info = describe(SNAPSHOT)
    if manifest.get("sha256") and manifest["sha256"] != info["sha256"] and args.source == "snapshot":
        sys.exit("Snapshot sha256 does not match manifest.json – file was modified")
    manifest.update(info)
    with open(MANIFEST, "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, indent=2)
        fh.write("\n")
    log(f"Raw file: {info['rows']} rows, {info['columns']} columns, {info['bytes']} bytes, "
        f"sha256={info['sha256'][:16]}...")
    if not MIN_BYTES <= info["bytes"] <= MAX_BYTES:
        sys.exit(f"Raw size {info['bytes']} B is outside the allowed 1–5 Mo range")
    log("Size check OK (between 1 Mo and 5 Mo)")

    if args.no_upload:
        local_bronze = os.path.join(REPO_ROOT, "data", "bronze", "usgs")
        os.makedirs(local_bronze, exist_ok=True)
        shutil.copy2(SNAPSHOT, os.path.join(local_bronze, RAW_FILE_NAME))
        shutil.copy2(MANIFEST, os.path.join(local_bronze, "manifest.json"))
        log(f"--no-upload: copied to local lakehouse {local_bronze} (S3 skipped)")
        return
    bucket = os.environ.get("S3_BUCKET")
    if not bucket:
        sys.exit("Set S3_BUCKET to your Onyxia bucket name (your Onyxia username)")
    prefix = f"{PROJECT_PREFIX}/bronze/usgs"
    upload({f"{prefix}/{RAW_FILE_NAME}": SNAPSHOT, f"{prefix}/manifest.json": MANIFEST}, bucket)
    log("Bronze ingestion done")


if __name__ == "__main__":
    main()
