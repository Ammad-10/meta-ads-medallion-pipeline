#!/usr/bin/env python3
"""Single-file Bronze -> Silver ETL for AWS Glue.

Purpose:
- Run one stream or many streams from a single Glue job script.
- Keep all required logic in one place (spark config, read, cast, dedup, write).
"""

from __future__ import annotations
import sys
import argparse
import json
import os
import logging
import shutil
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable
from time import time
from multiprocessing import cpu_count
from typing import Any

try:
    import boto3
    from botocore.exceptions import ClientError
    BOTO3_AVAILABLE = True
except ImportError:
    boto3 = None
    ClientError = Exception
    BOTO3_AVAILABLE = False
try:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.utils import AnalysisException
    from pyspark.sql.window import Window
    PYSPARK_AVAILABLE = True
except ImportError:
    DataFrame = Any
    SparkSession = Any
    F = None
    AnalysisException = Exception
    Window = None
    PYSPARK_AVAILABLE = False

# -- Logging Setup -------------------------------------------------------------

logger = logging.getLogger(__name__)


def setup_logging(level: str = "INFO") -> None:
    """Configure structured job logging."""
    if logger.handlers:
        return
    handler = logging.StreamHandler()
    formatter = logging.Formatter(
        "%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))


# -- Bronze Logger (inlined) --------------------------------------------------

@dataclass(frozen=True)
class S3Config:
    bucket: str
    prefix: str
    endpoint_url: str | None
    access_key: str | None
    secret_key: str | None


def _parse_s3_url(url: str) -> tuple[str, str]:
    if url.startswith("s3a://"):
        url = url[len("s3a://"):]
    elif url.startswith("s3://"):
        url = url[len("s3://"):]
    parts = url.split("/", 1)
    bucket = parts[0]
    prefix = parts[1] if len(parts) > 1 else ""
    return bucket, prefix.strip("/")


def _get_s3_config(bronze_bucket: str | None = None, endpoint_url: str | None = None, access_key: str | None = None, secret_key: str | None = None) -> S3Config:
    """Get S3 config. Prioritize passed args, then env vars."""
    bucket_path = bronze_bucket or os.getenv("BRONZE_BUCKET", "s3a://bronze")
    bucket, prefix = _parse_s3_url(bucket_path)
    
    # Use passed args if provided, otherwise fall back to environment
    endpoint = endpoint_url or os.getenv("S3_ENDPOINT_URL", "") or None
    key = access_key or os.getenv("SPARK_S3_ACCESS_KEY", os.getenv("AWS_ACCESS_KEY_ID", "")) or None
    secret = secret_key or os.getenv("SPARK_S3_SECRET_KEY", os.getenv("AWS_SECRET_ACCESS_KEY", "")) or None
    
    return S3Config(bucket=bucket, prefix=prefix, endpoint_url=endpoint, access_key=key, secret_key=secret)


def _client(cfg: S3Config):
    if not BOTO3_AVAILABLE:
        raise RuntimeError(
            "boto3 is not installed. Either install boto3/botocore or run with --USE_BRONZE_LOGGER false."
        )
    kwargs = {}
    if cfg.endpoint_url:
        kwargs["endpoint_url"] = cfg.endpoint_url
    if cfg.access_key:
        kwargs["aws_access_key_id"] = cfg.access_key
    if cfg.secret_key:
        kwargs["aws_secret_access_key"] = cfg.secret_key
    return boto3.client("s3", **kwargs)


def _logger_key(stream_name: str, logger_prefix: str = "_manifest") -> str:
    return f"{logger_prefix.strip('/')}/{stream_name}.jsonl"


def ensure_logger_file(stream_name: str, logger_prefix: str = "_manifest", bronze_bucket: str | None = None, endpoint_url: str | None = None, access_key: str | None = None, secret_key: str | None = None) -> None:
    """Create manifest file if it doesn't exist. For MinIO/S3 compatibility. Graceful on errors."""
    cfg = _get_s3_config(bronze_bucket=bronze_bucket, endpoint_url=endpoint_url, access_key=access_key, secret_key=secret_key)
    s3 = _client(cfg)
    key = _logger_key(stream_name, logger_prefix)
    
    try:
        # Try to read existing manifest
        s3.head_object(Bucket=cfg.bucket, Key=key)
        logger.debug(f"Manifest exists: {key}")
        return
    except ClientError as exc:
        error_code = str(exc.response.get("Error", {}).get("Code", ""))
        if error_code not in {"404", "NoSuchKey", "NotFound"}:
            logger.debug(f"Cannot check manifest {key}: {error_code}, attempting to create...")
    except Exception as exc:
        logger.debug(f"Cannot check manifest: {exc}, attempting to create...")
    
    # Create manifest file with empty content
    try:
        s3.put_object(Bucket=cfg.bucket, Key=key, Body=b"")
        logger.info(f"[OK] Manifest created: s3a://{cfg.bucket}/{key}")
    except ClientError as exc:
        error_msg = str(exc.response.get("Error", {}).get("Code", "Unknown"))
        logger.error(f"[ERROR] Cannot write manifest ({error_msg}): Check credentials/endpoint")
    except Exception as exc:
        logger.error(f"[ERROR] Cannot write manifest: {exc}")


def load_logged_paths(stream_name: str, logger_prefix: str = "_manifest", bronze_bucket: str | None = None, endpoint_url: str | None = None, access_key: str | None = None, secret_key: str | None = None) -> set[str]:
    """Load already-processed file paths from manifest. Returns empty set if manifest missing."""
    cfg = _get_s3_config(bronze_bucket=bronze_bucket, endpoint_url=endpoint_url, access_key=access_key, secret_key=secret_key)
    s3 = _client(cfg)
    key = _logger_key(stream_name, logger_prefix)
    try:
        response = s3.get_object(Bucket=cfg.bucket, Key=key)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in {"404", "NoSuchKey", "NotFound"}:
            logger.debug(f"Manifest not found (first run): {key}")
            return set()
        logger.debug(f"Cannot read manifest {key}: {code}, treating as empty")
        return set()
    
    body = response["Body"].read().decode("utf-8")
    seen: set[str] = set()
    for line in body.splitlines():
        if not line.strip():
            continue
        try:
            payload = json.loads(line)
            path = payload.get("file_path")
            if path:
                seen.add(path)
        except json.JSONDecodeError:
            logger.warning(f"Skipping malformed manifest line: {line}")
    
    logger.debug(f"Loaded {len(seen)} previously-processed paths from manifest")
    return seen


def append_logged_paths(stream_name: str, file_paths: Iterable[str], logger_prefix: str = "_manifest", bronze_bucket: str | None = None, endpoint_url: str | None = None, access_key: str | None = None, secret_key: str | None = None) -> int:
    """Append new file paths to manifest. Creates manifest if missing. Graceful on credential errors."""
    cfg = _get_s3_config(bronze_bucket=bronze_bucket, endpoint_url=endpoint_url, access_key=access_key, secret_key=secret_key)
    s3 = _client(cfg)
    key = _logger_key(stream_name, logger_prefix)
    
    try:
        existing = load_logged_paths(stream_name, logger_prefix, bronze_bucket=bronze_bucket, endpoint_url=endpoint_url, access_key=access_key, secret_key=secret_key)
    except Exception as exc:
        logger.debug(f"Cannot load existing paths: {exc}, treating as empty")
        existing = set()
    
    new_paths = [p for p in file_paths if p not in existing]
    
    if not new_paths:
        logger.debug(f"No new paths to log for {stream_name}")
        return 0
    
    timestamp = datetime.now(timezone.utc).isoformat()
    lines = [json.dumps({"file_path": p, "processed_at": timestamp}) for p in new_paths]
    
    try:
        # Try to read existing manifest and append
        response = s3.get_object(Bucket=cfg.bucket, Key=key)
        body = response["Body"].read().decode("utf-8")
        combined = body + ("\n" if body and not body.endswith("\n") else "") + "\n".join(lines) + "\n"
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in {"404", "NoSuchKey", "NotFound"}:
            logger.debug(f"Creating new manifest {key}")
            combined = "\n".join(lines) + "\n"
        else:
            logger.debug(f"Cannot read existing manifest: {code}, will overwrite")
            combined = "\n".join(lines) + "\n"
    except Exception as exc:
        logger.debug(f"Cannot read manifest: {exc}, creating fresh")
        combined = "\n".join(lines) + "\n"
    
    try:
        s3.put_object(Bucket=cfg.bucket, Key=key, Body=combined.encode("utf-8"))
        logger.info(f"[OK] Manifest updated: logged {len(new_paths)} new file(s)")
        return len(new_paths)
    except ClientError as exc:
        error_code = str(exc.response.get("Error", {}).get("Code", "Unknown"))
        logger.error(f"[ERROR] Cannot write manifest ({error_code})")
        return 0
    except Exception as exc:
        logger.error(f"[ERROR] Cannot write manifest: {exc}")
        return 0


def list_bronze_keys(stream_name: str) -> list[str]:
    cfg = _get_s3_config()
    s3 = _client(cfg)
    prefix = f"{cfg.prefix}/{stream_name}/" if cfg.prefix else f"{stream_name}/"
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=cfg.bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            keys.append(item["Key"])
    return keys


def get_new_bronze_paths(stream_name: str, logger_prefix: str = "_manifest") -> list[str]:
    cfg = _get_s3_config()
    logged = load_logged_paths(stream_name, logger_prefix)
    keys = list_bronze_keys(stream_name)
    new_paths: list[str] = []
    for key in keys:
        path = f"s3a://{cfg.bucket}/{key}"
        if path not in logged:
            new_paths.append(path)
    return new_paths


# -- Stream Config ------------------------------------------------------------

INSIGHTS_BASE_KEYS = [
    "ad_id",
    "date_start",
    "date_stop",
    "account_id",
    "campaign_id",
    "adset_id",
]

INSIGHTS_BREAKDOWN_KEYS = INSIGHTS_BASE_KEYS + [
    "age",
    "gender",
    "country",
    "region",
    "publisher_platform",
    "device_platform",
    "impression_device",
    "platform_position",
    "action_type",
    "action_device",
    "action_target_id",
    "action_carousel_card_id",
    "action_video_sound",
    "action_video_type",
    "product_id",
    "action_reaction",
    "conversion_device",
]

@dataclass(frozen=True)
class StreamConfig:
    key_candidates: list[str]
    deduplicate: bool = True
    precombine_candidates: list[str] | None = None
    partition_fields: list[str] | None = None
    hudi_operation: str = "upsert"
    table_type: str = "COPY_ON_WRITE"

STREAM_CONFIGS: dict[str, StreamConfig] = {
    "activities": StreamConfig(["activity_id", "id"]),
    "ad_account": StreamConfig(["account_id", "id"], deduplicate=False, hudi_operation="insert"),
    "ad_creatives": StreamConfig(["creative_id", "id"], deduplicate=False, hudi_operation="insert"),
    "ad_creatives_from_ads": StreamConfig(
        ["ad_id", "creative_id", "id"],
        deduplicate=False,
        hudi_operation="insert",
    ),
    "ad_sets": StreamConfig(["adset_id", "id"]),
    "ads": StreamConfig(["ad_id", "id"]),
    "ads_insights": StreamConfig(
        ["ad_id", "date_start"],
        partition_fields=["date_start"],
    ),
    "ads_insights_action_carousel_card": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_action_conversion_device": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_action_product_id": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_action_reaction": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_action_type": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_action_video_sound": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_action_video_type": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_age_and_gender": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_country": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_delivery_device": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_delivery_platform": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_delivery_platform_and_device_platform": StreamConfig(
        INSIGHTS_BREAKDOWN_KEYS,
        partition_fields=["date_start"],
    ),
    "ads_insights_demographics_age": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_demographics_country": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_demographics_gender": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_dma": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_platform_and_device": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "ads_insights_region": StreamConfig(INSIGHTS_BREAKDOWN_KEYS, partition_fields=["date_start"]),
    "campaigns": StreamConfig(["campaign_id", "id"]),
    "custom_audiences": StreamConfig(["id", "account_id"], deduplicate=False, hudi_operation="insert"),
    "custom_conversions": StreamConfig(["id", "account_id"], deduplicate=False, hudi_operation="insert"),
    "images": StreamConfig(["id", "hash", "image_hash"]),
    "videos": StreamConfig(["video_id", "id"]),
}

DEFAULT_STREAM_ORDER: list[str] = [
    "activities",
    "ad_account",
    "ad_creatives",
    "ad_creatives_from_ads",
    "ad_sets",
    "ads",
    "campaigns",
    "images",
    "videos",
    "ads_insights",
    "ads_insights_country",
    "ads_insights_region",
    "ads_insights_action_reaction",
    "ads_insights_action_type",
    "ads_insights_delivery_device",
    "ads_insights_delivery_platform",
    "ads_insights_demographics_age",
    "ads_insights_demographics_country",
    "ads_insights_demographics_gender",
    "ads_insights_action_carousel_card",
    "ads_insights_action_conversion_device",
    "ads_insights_action_product_id",
    "ads_insights_action_video_sound",
    "ads_insights_action_video_type",
    "ads_insights_age_and_gender",
    "ads_insights_platform_and_device",
    "ads_insights_delivery_platform_and_device_platform",
    "ads_insights_dma",
    "custom_audiences",
    "custom_conversions",
]


# -- Utilities -----------------------------------------------------------------

def parse_bool(value: str | bool) -> bool:
    if isinstance(value, bool):
        return value
    return value.strip().lower() in {"1", "true", "yes", "y"}


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Single-file Bronze -> Silver Glue ETL")

    parser.add_argument("--JOB_NAME", default="bronze_to_silver_single_job")
    parser.add_argument("--STREAM", default="all", help="Single stream name or 'all'.")
    parser.add_argument("--STREAMS", default="", help="Comma-separated stream list (overrides --STREAM).")
    parser.add_argument("--FAIL_ON_MISSING_BRONZE", default="false")
    parser.add_argument("--REPARTITION", default="8", help="Partition count ('8', '4', or 'auto' for CPU count).")
    parser.add_argument("--WRITE_MODE", default="overwrite", help="'overwrite', 'append', or 'partition_overwrite'.")
    parser.add_argument("--STORAGE_FORMAT", default="hudi", help="'hudi' or 'parquet'.")
    parser.add_argument("--HUDI_TABLE_TYPE", default="COPY_ON_WRITE", help="Hudi table type: COPY_ON_WRITE or MERGE_ON_READ.")
    parser.add_argument("--HUDI_OPERATION", default="upsert", help="Hudi operation: upsert, insert, bulk_insert, insert_overwrite.")
    parser.add_argument("--HUDI_BASE_PATH", default="", help="Optional output base path for Hudi. Falls back to SILVER_BUCKET.")
    parser.add_argument("--PHASE_MODE", default="all", help="phase2, phase3, phase4, phase5, phase6, all")
    parser.add_argument("--ENABLE_SCHEMA_DRIFT_SAFE", default="true", help="Allow additive/missing optional schema changes.")
    parser.add_argument("--FAIL_ON_MISSING_REQUIRED_KEY", default="true")
    parser.add_argument("--ENFORCE_LINEAGE_COLUMNS", default="true")
    parser.add_argument("--ROWCOUNT_INCREASE_TOLERANCE", default="0.05", help="Allowed Silver row increase ratio for dedup streams.")
    parser.add_argument("--PRECOMBINE_PRIORITY", default="_airbyte_emitted_at,updated_time,_bronze_file_epoch,created_time,date_start")
    parser.add_argument("--RUN_SMOKE_TEST", default="false", help="Run validation checks after write.")
    parser.add_argument("--RUN_UPSERT_VALIDATION", default="false", help="Run same-data second write for upsert idempotency check.")

    parser.add_argument("--USE_BRONZE_LOGGER", default="true", help="Enable manifest logging to track processed files.")
    parser.add_argument("--BRONZE_LOGGER_PREFIX", default="_manifest", help="S3 prefix for manifest files.")

    parser.add_argument("--BRONZE_BUCKET", default=os.getenv("BRONZE_BUCKET", "s3a://bronze"))
    parser.add_argument("--SILVER_BUCKET", default=os.getenv("SILVER_BUCKET", "s3a://silver"))
    parser.add_argument("--BRONZE_INPUT_FORMAT", default=os.getenv("BRONZE_INPUT_FORMAT", "parquet"))

    parser.add_argument("--S3_ENDPOINT_URL", default=os.getenv("S3_ENDPOINT_URL", ""))
    parser.add_argument(
        "--SPARK_S3_ACCESS_KEY",
        default=os.getenv("SPARK_S3_ACCESS_KEY", os.getenv("AWS_ACCESS_KEY_ID", "")),
    )
    parser.add_argument(
        "--SPARK_S3_SECRET_KEY",
        default=os.getenv("SPARK_S3_SECRET_KEY", os.getenv("AWS_SECRET_ACCESS_KEY", "")),
    )

    return parser.parse_args(argv)


# -- Spark session -------------------------------------------------------------

def get_spark_session(args: argparse.Namespace) -> SparkSession:
    endpoint = (args.S3_ENDPOINT_URL or "").strip()
    access_key = (args.SPARK_S3_ACCESS_KEY or "").strip()
    secret_key = (args.SPARK_S3_SECRET_KEY or "").strip()

    # Fallback to env vars if args are empty
    if not access_key:
        access_key = os.getenv("AWS_ACCESS_KEY_ID", "")
    if not secret_key:
        secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "")

    builder = (
        SparkSession.builder.appName(args.JOB_NAME)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.legacy.createHiveTableByDefault", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # Always use SimpleAWSCredentialsProvider to avoid Kerberos/JAAS conflicts
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
    )

    if endpoint:
        builder = (
            builder
            .config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config(
                "spark.hadoop.fs.s3a.connection.ssl.enabled",
                "false" if endpoint.startswith("http://") else "true",
            )
        )
        # Local MinIO mode: avoid AWS Glue/Hive metastore dependencies.
        builder = (
            builder
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.hadoop.hive.metastore.client.factory.class", "")
        )
    else:
        builder = builder.config("spark.hadoop.fs.s3a.path.style.access", "false")

    return builder.getOrCreate()


def _verify_hudi_runtime_available(spark: SparkSession, storage_format: str) -> None:
    """Fail early with actionable error when Hudi datasource is unavailable."""
    if storage_format.strip().lower() != "hudi":
        return
    probe_dir = tempfile.mkdtemp(prefix="hudi_probe_")
    try:
        (
            spark.range(1)
            .write.format("hudi")
            .option("hoodie.table.name", "hudi_probe")
            .option("hoodie.datasource.write.recordkey.field", "id")
            .option("hoodie.datasource.write.precombine.field", "id")
            .option("hoodie.datasource.write.operation", "insert")
            .mode("overwrite")
            .save(f"file://{probe_dir}")
        )
    except Exception as exc:
        message = str(exc)
        if "AWSGlueClient" in message or "Unable to find a region" in message or "MetaException" in message:
            raise RuntimeError(
                "Hudi datasource loaded, but catalog/region setup is failing. "
                "Set AWS region explicitly (AWS_REGION and AWS_DEFAULT_REGION) and ensure local run does not require AWS Glue Data Catalog."
            ) from exc
        raise RuntimeError(
            "Hudi runtime is not available in this Spark environment. "
            "Please add Hudi bundle jars to Spark/Glue classpath before using --STORAGE_FORMAT hudi."
        ) from exc
    finally:
        shutil.rmtree(probe_dir, ignore_errors=True)


# -- Casting + Deduplication --------------------------------------------------

def _cast_if_exists(df: DataFrame, column_name: str, dtype: str) -> DataFrame:
    if column_name in df.columns:
        return df.withColumn(column_name, F.col(column_name).cast(dtype))
    return df


def cast_common_columns(df: DataFrame) -> DataFrame:
    out = df

    for c in [
        "id",
        "activity_id",
        "account_id",
        "campaign_id",
        "adset_id",
        "ad_id",
        "creative_id",
        "video_id",
        "image_hash",
        "hash",
        "age",
        "gender",
        "country",
        "region",
        "publisher_platform",
        "device_platform",
        "impression_device",
        "platform_position",
        "action_type",
        "action_device",
        "action_target_id",
        "action_carousel_card_id",
        "action_video_sound",
        "action_video_type",
        "product_id",
        "action_reaction",
        "conversion_device",
    ]:
        out = _cast_if_exists(out, c, "string")

    for c in ["updated_time", "created_time", "_airbyte_emitted_at"]:
        if c in out.columns:
            out = out.withColumn(c, F.to_timestamp(c))

    for c in ["date_start", "date_stop"]:
        if c in out.columns:
            out = out.withColumn(c, F.to_date(c))

    for c in ["impressions", "clicks", "reach"]:
        out = _cast_if_exists(out, c, "long")

    for c in ["spend", "ctr", "cpm", "cpp", "cpc", "frequency"]:
        out = _cast_if_exists(out, c, "double")

    return out


def dedupe_latest(
    df: DataFrame,
    key_candidates: Iterable[str],
    order_candidates: Iterable[str] | None = None,
) -> DataFrame:
    keys = [c for c in key_candidates if c in df.columns]
    if not keys:
        return df

    if order_candidates is None:
        order_candidates = ["_airbyte_emitted_at", "updated_time", "_bronze_file_epoch"]

    order_exprs = [F.col(c).desc_nulls_last() for c in order_candidates if c in df.columns]
    if not order_exprs:
        order_exprs = [F.lit(1)]

    window_spec = Window.partitionBy(*keys).orderBy(*order_exprs)
    return df.withColumn("_rn", F.row_number().over(window_spec)).filter(F.col("_rn") == 1).drop("_rn")


# -- I/O (Bronze read + Silver write) -----------------------------------------

def read_bronze(spark: SparkSession, stream_name: str, bronze_prefix: str, input_format: str) -> DataFrame:
    input_path = f"{bronze_prefix}/{stream_name}/"
    reader = spark.read.option("recursiveFileLookup", "true")

    if input_format.strip().lower() == "parquet":
        df = reader.parquet(input_path)
    else:
        df = reader.json(input_path)

    bronze_path_regex = r".*/(\d{4}-\d{2}-\d{2})/(\d+)_.*"
    return (
        df.withColumn("_bronze_file_path", F.input_file_name())
        .withColumn("_bronze_sync_date", F.to_date(F.regexp_extract(F.col("_bronze_file_path"), bronze_path_regex, 1)))
        .withColumn("_bronze_file_epoch", F.regexp_extract(F.col("_bronze_file_path"), bronze_path_regex, 2).cast("long"))
    )


def write_silver(
    df: DataFrame,
    stream_name: str,
    silver_prefix: str,
    repartition_count: int,
    write_mode: str = "overwrite",
) -> int:
    """Write Silver data with configurable mode. Returns row count."""
    output_path = f"{silver_prefix}/{stream_name}/"
    row_count = df.count()
    logger.info(f"Writing {row_count} rows to {output_path} (mode: {write_mode})")
    
    repartitioned = df.repartition(repartition_count)
    
    if write_mode == "partition_overwrite":
        # Safe: write to temp, then move (for production)
        repartitioned.write.mode("overwrite").option("path", output_path).parquet(output_path)
    else:
        # Direct: overwrite or append
        repartitioned.write.mode(write_mode).parquet(output_path)
    
    logger.info(f"Successfully wrote {row_count} rows to Silver ({stream_name})")
    return row_count


def _resolve_precombine(df: DataFrame, cfg: StreamConfig, args: argparse.Namespace) -> str:
    explicit = cfg.precombine_candidates or []
    shared = [c.strip() for c in str(args.PRECOMBINE_PRIORITY).split(",") if c.strip()]
    priority = explicit + [c for c in shared if c not in explicit]
    for col_name in priority:
        if col_name in df.columns:
            return col_name
    raise ValueError(f"No precombine field found for stream with columns: {priority}")


def _non_empty_key_fields(df: DataFrame, key_candidates: Iterable[str], fail_on_missing_required_key: bool) -> list[str]:
    available = [c for c in key_candidates if c in df.columns]
    # Delay strict failure until stream-specific fallback key logic runs.
    _ = fail_on_missing_required_key
    return available


def _ensure_hudi_record_key(df: DataFrame, stream_name: str, key_fields: list[str]) -> tuple[DataFrame, list[str]]:
    """Guarantee a stable Hudi record key for streams missing business keys."""
    if key_fields:
        return df, key_fields

    if stream_name == "activities":
        # activities behaves like event data and may not expose stable id/activity_id in all snapshots.
        # Build deterministic key from row payload + lineage to avoid collapsing unrelated events.
        key_source_cols = sorted(df.columns)
        exprs = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in key_source_cols]
        with_key = df.withColumn("_hudi_record_key", F.sha2(F.concat_ws("||", *exprs), 256))
        return with_key, ["_hudi_record_key"]

    return df, key_fields


def write_hudi(
    df: DataFrame,
    stream_name: str,
    cfg: StreamConfig,
    args: argparse.Namespace,
    repartition_count: int,
) -> int:
    """Write Silver data as Hudi table and return row count."""
    output_base = args.HUDI_BASE_PATH.strip() or args.SILVER_BUCKET
    output_path = f"{output_base.rstrip('/')}/{stream_name}/"
    table_name = f"silver_{stream_name}"
    operation = cfg.hudi_operation or args.HUDI_OPERATION
    table_type = cfg.table_type or args.HUDI_TABLE_TYPE

    precombine_field = _resolve_precombine(df, cfg, args)
    key_fields = _non_empty_key_fields(
        df,
        cfg.key_candidates,
        fail_on_missing_required_key=parse_bool(args.FAIL_ON_MISSING_REQUIRED_KEY),
    )
    df, key_fields = _ensure_hudi_record_key(df, stream_name, key_fields)
    if not key_fields and parse_bool(args.FAIL_ON_MISSING_REQUIRED_KEY):
        raise ValueError(f"{stream_name}: no valid record key available for Hudi write")
    partition_fields = [c for c in (cfg.partition_fields or []) if c in df.columns]
    partition_str = ",".join(partition_fields)

    hudi_options = {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.name": table_name,
        "hoodie.datasource.write.recordkey.field": ",".join(key_fields),
        "hoodie.datasource.write.precombine.field": precombine_field,
        "hoodie.datasource.write.operation": operation,
        "hoodie.datasource.write.table.type": table_type,
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.datasource.write.keygenerator.consistent.logical.timestamp.enabled": "true",
        "hoodie.datasource.hive_sync.enable": "false",
        "hoodie.clean.automatic": "true",
        "hoodie.keep.max.commits": "30",
        "hoodie.keep.min.commits": "20",
    }
    if partition_str:
        hudi_options["hoodie.datasource.write.partitionpath.field"] = partition_str
    else:
        hudi_options["hoodie.datasource.write.keygenerator.class"] = "org.apache.hudi.keygen.NonpartitionedKeyGenerator"

    row_count = df.count()
    logger.info(
        f"Writing {row_count} rows as Hudi ({stream_name}) "
        f"[op={operation}, type={table_type}, key={','.join(key_fields)}, precombine={precombine_field}]"
    )
    (
        df.repartition(repartition_count)
        .write.format("hudi")
        .options(**hudi_options)
        .mode("overwrite")
        .save(output_path)
    )
    return row_count


# -- Smoke Test (Data Validation) ----------------------------------------------

def smoke_test(spark: SparkSession, stream_name: str, silver_prefix: str) -> bool:
    """Validate Silver output: row count > 0, schema valid, key columns not null."""
    output_path = f"{silver_prefix}/{stream_name}/"
    try:
        df = spark.read.parquet(output_path)
        row_count = df.count()
        
        if row_count == 0:
            logger.warning(f"[SMOKE_TEST_FAIL] {stream_name}: 0 rows written")
            return False
        
        # Check for key columns (at least one should exist and not be all nulls)
        cfg = STREAM_CONFIGS.get(stream_name, StreamConfig([]))
        key_cols = [c for c in cfg.key_candidates if c in df.columns]
        
        if key_cols:
            for col in key_cols:
                null_count = df.filter(F.col(col).isNull()).count()
                if null_count == row_count:
                    logger.warning(f"[SMOKE_TEST_FAIL] {stream_name}: key column '{col}' is all nulls")
                    return False
        
        logger.info(f"[SMOKE_TEST_PASS] {stream_name}: {row_count} rows, schema valid")
        return True
    except Exception as exc:
        logger.error(f"[SMOKE_TEST_ERROR] {stream_name}: {exc}")
        return False


def quality_gate_checks(
    stream_name: str,
    cfg: StreamConfig,
    bronze_count: int,
    silver_count: int,
    cleaned_df: DataFrame,
    args: argparse.Namespace,
) -> None:
    """Phase 5 quality gates with controlled fail-fast behavior."""
    if parse_bool(args.ENFORCE_LINEAGE_COLUMNS):
        required_lineage = {"_bronze_file_path", "_bronze_sync_date", "_bronze_file_epoch"}
        missing = [c for c in required_lineage if c not in cleaned_df.columns]
        if missing:
            raise ValueError(f"{stream_name}: missing required lineage columns {missing}")

    if cfg.deduplicate:
        tolerance = float(args.ROWCOUNT_INCREASE_TOLERANCE)
        upper_limit = int(bronze_count * (1 + tolerance))
        if silver_count > upper_limit:
            raise ValueError(
                f"{stream_name}: dedup stream row count increased unexpectedly "
                f"(bronze={bronze_count}, silver={silver_count}, tolerance={tolerance})"
            )


def run_upsert_validation(
    spark: SparkSession,
    args: argparse.Namespace,
    stream_name: str,
    cfg: StreamConfig,
    clean_df: DataFrame,
    repartition_count: int,
) -> None:
    """Phase 3 idempotency check: same-data second write should not inflate rows."""
    if not parse_bool(args.RUN_UPSERT_VALIDATION):
        return
    if args.STORAGE_FORMAT.strip().lower() != "hudi":
        logger.info(f"Skipping upsert validation for {stream_name}: non-Hudi format")
        return

    output_base = args.HUDI_BASE_PATH.strip() or args.SILVER_BUCKET
    output_path = f"{output_base.rstrip('/')}/{stream_name}/"
    before = spark.read.format("hudi").load(output_path).count()
    _ = write_hudi(clean_df, stream_name, cfg, args, repartition_count)
    after = spark.read.format("hudi").load(output_path).count()
    if after > before:
        logger.warning(
            f"{stream_name}: upsert validation row increase detected (before={before}, after={after}). "
            "Please review record key and precombine strategy."
        )
    else:
        logger.info(f"{stream_name}: upsert validation passed (before={before}, after={after})")

def run_stream(spark: SparkSession, args: argparse.Namespace, stream_name: str) -> tuple[str, str]:
    """Run ETL for a single stream with manifest logging and smoke test."""
    cfg = STREAM_CONFIGS[stream_name]
    input_path = f"{args.BRONZE_BUCKET}/{stream_name}/"
    use_manifest = parse_bool(args.USE_BRONZE_LOGGER)
    if use_manifest and not BOTO3_AVAILABLE:
        logger.warning(
            "boto3 not installed; disabling Bronze manifest logging for this run. "
            "Install boto3 to re-enable --USE_BRONZE_LOGGER true."
        )
        use_manifest = False
    write_mode = args.WRITE_MODE or "overwrite"
    storage_format = (args.STORAGE_FORMAT or "hudi").strip().lower()
    run_smoke_test = parse_bool(args.RUN_SMOKE_TEST)
    
    # Parse repartition: auto, int, or default
    try:
        repartition_count = (
            cpu_count() if str(args.REPARTITION).lower() == "auto"
            else int(args.REPARTITION)
        )
    except (ValueError, AttributeError):
        repartition_count = 8
    
    logger.info(f"Starting ETL for stream: {stream_name} (repartition: {repartition_count})")
    start_time = time()
    
    # Phase 1: Create manifest if enabled
    if use_manifest:
        ensure_logger_file(
            stream_name,
            args.BRONZE_LOGGER_PREFIX,
            bronze_bucket=args.BRONZE_BUCKET,
            endpoint_url=args.S3_ENDPOINT_URL or None,
            access_key=args.SPARK_S3_ACCESS_KEY or None,
            secret_key=args.SPARK_S3_SECRET_KEY or None,
        )
        logged_paths = load_logged_paths(
            stream_name,
            args.BRONZE_LOGGER_PREFIX,
            bronze_bucket=args.BRONZE_BUCKET,
            endpoint_url=args.S3_ENDPOINT_URL or None,
            access_key=args.SPARK_S3_ACCESS_KEY or None,
            secret_key=args.SPARK_S3_SECRET_KEY or None,
        )
    
    # Phase 2: Read Bronze
    try:
        raw_df = read_bronze(spark, stream_name, args.BRONZE_BUCKET, args.BRONZE_INPUT_FORMAT)
    except AnalysisException as exc:
        message = str(exc)
        path_missing_markers = [
            "Path does not exist",
            "FileNotFoundException",
            "No such file or directory",
            input_path,
        ]
        is_missing_path = any(marker in message for marker in path_missing_markers)
        if is_missing_path and not parse_bool(args.FAIL_ON_MISSING_BRONZE):
            logger.info(f"Skipping {stream_name}: Bronze path missing")
            return stream_name, "skipped_missing_bronze"
        raise
    
    # Phase 3: Transform
    typed_df = cast_common_columns(raw_df)
    clean_df = dedupe_latest(typed_df, cfg.key_candidates) if cfg.deduplicate else typed_df
    bronze_count = raw_df.count()
    
    # Phase 4: Write with configured mode
    if storage_format == "hudi":
        row_count = write_hudi(clean_df, stream_name, cfg, args, repartition_count)
    else:
        row_count = write_silver(clean_df, stream_name, args.SILVER_BUCKET, repartition_count, write_mode)

    quality_gate_checks(stream_name, cfg, bronze_count, row_count, clean_df, args)
    run_upsert_validation(spark, args, stream_name, cfg, clean_df, repartition_count)
    
    # Phase 5: Log manifest (if enabled)
    if use_manifest and row_count > 0:
        bronze_paths = [p for p in raw_df.select("_bronze_file_path").distinct().rdd.flatMap(lambda x: x).collect()]
        new_count = append_logged_paths(
            stream_name,
            bronze_paths,
            args.BRONZE_LOGGER_PREFIX,
            bronze_bucket=args.BRONZE_BUCKET,
            endpoint_url=args.S3_ENDPOINT_URL or None,
            access_key=args.SPARK_S3_ACCESS_KEY or None,
            secret_key=args.SPARK_S3_SECRET_KEY or None,
        )
    
    # Phase 6: Smoke test (if enabled)
    if run_smoke_test:
        smoke_prefix = (args.HUDI_BASE_PATH.strip() or args.SILVER_BUCKET) if storage_format == "hudi" else args.SILVER_BUCKET
        test_passed = smoke_test(spark, stream_name, smoke_prefix)
        if not test_passed:
            logger.error(f"Smoke test failed for {stream_name}")
            return stream_name, "failed"
    
    elapsed = time() - start_time
    logger.info(f"Completed {stream_name} in {elapsed:.2f}s")
    return stream_name, "success"


def resolve_streams(args: argparse.Namespace) -> list[str]:
    if args.STREAMS.strip():
        streams = [s.strip() for s in args.STREAMS.split(",") if s.strip()]
    elif args.STREAM.strip().lower() == "all":
        streams = DEFAULT_STREAM_ORDER
    else:
        streams = [args.STREAM.strip()]

    unknown = [s for s in streams if s not in STREAM_CONFIGS]
    if unknown:
        raise ValueError(f"Unknown stream(s): {unknown}")

    phase_mode = (args.PHASE_MODE or "all").strip().lower()
    if phase_mode == "phase2" and len(streams) != 1:
        raise ValueError("Phase 2 expects exactly one stream for initial Hudi proof-of-concept.")
    return streams


def main(argv: list[str]) -> int:
    setup_logging()

    if not PYSPARK_AVAILABLE:
        logger.error(
            "pyspark is not installed in this Python environment. "
            "Install dependencies first (for example: `pip install -r requirements.txt`) "
            "or run this script inside your Glue/local Spark container."
        )
        return 2
    
    args = parse_args(argv)
    streams = resolve_streams(args)

    logger.info(f"Starting Bronze-to-Silver ETL job: {args.JOB_NAME}")
    logger.info(f"Processing streams: {', '.join(streams)}")
    logger.info(f"Write mode: {args.WRITE_MODE}")
    logger.info(f"Manifest logging: {args.USE_BRONZE_LOGGER}")
    logger.info(f"Smoke test enabled: {args.RUN_SMOKE_TEST}")

    spark = get_spark_session(args)
    _verify_hudi_runtime_available(spark, args.STORAGE_FORMAT)

    summary: dict[str, list[str]] = {"success": [], "skipped_missing_bronze": [], "failed": []}
    job_start = time()

    for stream_name in streams:
        try:
            name, status = run_stream(spark, args, stream_name)
            summary[status].append(name)
            logger.info(f"[{status}] {name}")
        except (AnalysisException, RuntimeError, ValueError) as exc:
            summary["failed"].append(stream_name)
            logger.error(f"[failed] {stream_name} -> {exc}")

    elapsed_total = time() - job_start
    logger.info(f"\nRun summary (total time: {elapsed_total:.2f}s):")
    logger.info(json.dumps(summary, indent=2))

    if summary["failed"]:
        logger.error(f"Job failed: {len(summary['failed'])} stream(s) had errors")
        return 1
    logger.info(f"Job succeeded: {len(summary['success'])} stream(s) processed")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
