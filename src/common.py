"""Shared helpers for every pipeline step (logging, paths, Spark session).

Every log line carries the UTC time, the Kubernetes namespace (= Onyxia ID,
e.g. ``user-xxx``) and the pod name, so that each screenshot of a log is a
valid piece of evidence on its own.
"""
from __future__ import annotations

import datetime as dt
import os
import socket

PROJECT_PREFIX = "bigdata_project"
RAW_FILE_NAME = "usgs_eq_m5_2015_2024.csv"
_NS_FILE = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"


def namespace() -> str:
    """Kubernetes namespace of the pod (Onyxia ID), or 'local' outside the cluster."""
    if os.path.exists(_NS_FILE):
        with open(_NS_FILE, encoding="utf-8") as fh:
            return fh.read().strip()
    return os.environ.get("KUBERNETES_NAMESPACE", "local")


def log(msg: str) -> None:
    now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"[{now}][ns={namespace()}][host={socket.gethostname()}] {msg}", flush=True)


def default_base() -> str:
    """Root of the lakehouse: S3 on Onyxia when S3_BUCKET is set, ./data locally."""
    bucket = os.environ.get("S3_BUCKET")
    if bucket:
        return f"s3a://{bucket}/{PROJECT_PREFIX}"
    return "data"


def path(base: str, *parts: str) -> str:
    return "/".join([base.rstrip("/"), *parts])


def s3_endpoint_url() -> str:
    """Onyxia exposes AWS_S3_ENDPOINT without scheme (e.g. minio.lab.sspcloud.fr)."""
    endpoint = os.environ.get("AWS_S3_ENDPOINT", "minio.lab.sspcloud.fr")
    return endpoint if endpoint.startswith("http") else f"https://{endpoint}"


def get_spark(app_name: str):
    """Spark session; configures S3A from the Onyxia environment variables if present."""
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        # vscode pod on onyxia: 2 GB limit and code-server already uses ~1 GB (oom kill otherwise)
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "512m"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")  # small data: avoid 200 tiny tasks
    )
    if os.environ.get("AWS_ACCESS_KEY_ID"):
        host = s3_endpoint_url().split("://", 1)[1]
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", host)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("AWS_SECRET_ACCESS_KEY", ""))
        )
        if os.environ.get("AWS_SESSION_TOKEN"):
            builder = builder.config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            ).config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    log(f"Spark {spark.version} started (app={app_name}, master={spark.sparkContext.master})")
    return spark
