#!/usr/bin/env python3
"""
Standalone Silver (Hudi) -> Gold (Postgres) ETL Script.
No external dependencies from the jobs.utils folder.
Includes Phase 3, 4, 5, and 6.
"""

from __future__ import annotations
import argparse
import os
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any

try:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
    PYSPARK_AVAILABLE = True
except ImportError:
    PYSPARK_AVAILABLE = False

# -- Utilities (Inlined) -------------------------------------------------------

def get_jdbc_url() -> str:
    host = os.getenv("RDS_HOST", "localhost")
    port = os.getenv("RDS_PORT", "5432")
    database = os.getenv("RDS_DB", "meta_ads_gold")
    return f"jdbc:postgresql://{host}:{port}/{database}"

def _jdbc_options() -> dict[str, str]:
    return {
        "url": get_jdbc_url(),
        "user": os.getenv("RDS_USER", ""),
        "password": os.getenv("RDS_PASSWORD", ""),
        "driver": "org.postgresql.Driver",
    }

def execute_sql(spark: SparkSession, sql: str) -> None:
    """Execute SQL on Postgres via JDBC."""
    opts = _jdbc_options()
    jvm = spark._jvm
    connection = None
    statement = None
    try:
        jvm.java.lang.Class.forName(opts["driver"])
        connection = jvm.java.sql.DriverManager.getConnection(
            opts["url"], opts["user"], opts["password"]
        )
        statement = connection.createStatement()
        statement.execute(sql)
    finally:
        if statement: statement.close()
        if connection: connection.close()

def get_spark_session(app_name: str) -> SparkSession:
    access_key = os.getenv("SPARK_S3_ACCESS_KEY", "")
    secret_key = os.getenv("SPARK_S3_SECRET_KEY", "")
    endpoint = os.getenv("S3_ENDPOINT_URL", "")

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        .config("spark.kryo.registrator", "org.apache.spark.HoodieKryoRegistrator")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false" if "http://" in endpoint else "true")
    )
    return builder.getOrCreate()

# -- Shared Helpers ------------------------------------------------------------

def _read_hudi(spark, base_path: str, stream: str) -> DataFrame:
    return spark.read.format("hudi").load(f"{base_path.rstrip('/')}/{stream}")

def _read_postgres(spark, query_sql: str) -> DataFrame:
    opts = _jdbc_options()
    return (
        spark.read.format("jdbc")
        .option("url", opts["url"])
        .option("dbtable", f"({query_sql}) src")
        .option("user", opts["user"])
        .option("password", opts["password"])
        .option("driver", opts["driver"])
        .load()
    )

def _write_append(df: DataFrame, table_name: str) -> None:
    opts = _jdbc_options()
    (
        df.write.format("jdbc")
        .option("url", opts["url"])
        .option("dbtable", table_name)
        .option("user", opts["user"])
        .option("password", opts["password"])
        .option("driver", opts["driver"])
        .mode("append")
        .save()
    )

def _extract_sum(col_name: str) -> F.Column:
    return F.expr(f"aggregate({col_name}, CAST(0.0 AS DOUBLE), (acc, x) -> acc + COALESCE(x.value, 0.0))")

def _extract_action(col_name: str, action_type: str) -> F.Column:
    return F.expr(f"aggregate(filter({col_name}, x -> x.action_type = '{action_type}'), CAST(0.0 AS DOUBLE), (acc, x) -> acc + COALESCE(x.value, 0.0))")

def _now_cols(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("effective_from", F.current_timestamp())
        .withColumn("effective_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
        .withColumn("created_at", F.current_timestamp())
        .withColumn("updated_at", F.current_timestamp())
    )

def _sql_literal(value: str | None) -> str:
    if value is None: return "NULL"
    return "'" + str(value).replace("'", "''") + "'"

# -- ETL Phases ----------------------------------------------------------------

def load_dimensions(spark, silver_base_path: str) -> None:
    print("Running Phase 3: Dimension Loading...")
    
    # 0. Seed basic data
    execute_sql(spark, "INSERT INTO gold.dim_platform (platform_code, platform_name) SELECT 'META', 'Meta Ads' WHERE NOT EXISTS (SELECT 1 FROM gold.dim_platform WHERE platform_code = 'META');")
    execute_sql(spark, "INSERT INTO gold.dim_tenant (tenant_id, tenant_name) SELECT 'default_client', 'Default Client' WHERE NOT EXISTS (SELECT 1 FROM gold.dim_tenant WHERE tenant_id = 'default_client');")
    execute_sql(spark, "TRUNCATE TABLE gold.dim_ad, gold.dim_ad_group, gold.dim_campaign, gold.dim_ad_account RESTART IDENTITY CASCADE;")

    tenant_sk = _read_postgres(spark, "SELECT tenant_sk FROM gold.dim_tenant LIMIT 1")
    platform_sk = _read_postgres(spark, "SELECT platform_sk FROM gold.dim_platform WHERE platform_code = 'META' LIMIT 1")

    # 1. Ad Account
    acc_raw = _read_hudi(spark, silver_base_path, "ad_account").select(
        F.coalesce(F.col("account_id"), F.col("id")).cast("string").alias("platform_account_id"),
        F.col("name").alias("account_name"),
        F.col("currency").alias("account_currency"),
        F.col("account_status").cast("string").alias("account_status"),
    )
    _write_append(_now_cols(acc_raw).crossJoin(tenant_sk).crossJoin(platform_sk), "gold.dim_ad_account")
    
    acc_map = _read_postgres(spark, "SELECT ad_account_sk, platform_account_id FROM gold.dim_ad_account WHERE is_current = true")

    # 2. Campaign
    camp_raw = _read_hudi(spark, silver_base_path, "campaigns").select(
        F.col("id").cast("string").alias("platform_campaign_id"),
        F.col("account_id").cast("string").alias("platform_account_id"),
        F.col("name").alias("campaign_name"),
        F.col("status").alias("campaign_status"),
        F.col("objective").alias("campaign_objective"),
        F.col("buying_type").alias("buying_type"),
        F.col("daily_budget").cast("decimal(18,6)").alias("daily_budget_local"),
    )
    camps = _now_cols(camp_raw.join(acc_map, on="platform_account_id")).crossJoin(tenant_sk).crossJoin(platform_sk)
    _write_append(camps.dropDuplicates(["platform_campaign_id"]), "gold.dim_campaign")

    camp_map = _read_postgres(spark, "SELECT campaign_sk, platform_campaign_id FROM gold.dim_campaign WHERE is_current = true")

    # 3. Ad Group
    ag_raw = _read_hudi(spark, silver_base_path, "ad_sets").select(
        F.col("id").cast("string").alias("platform_ad_group_id"),
        F.col("campaign_id").cast("string").alias("platform_campaign_id"),
        F.col("account_id").cast("string").alias("platform_account_id"),
        F.col("name").alias("ad_group_name"),
        F.col("effective_status").alias("ad_group_status"),
        F.col("daily_budget").cast("decimal(18,6)").alias("daily_budget_local"),
    )
    ags = _now_cols(ag_raw.join(acc_map, "platform_account_id").join(camp_map, "platform_campaign_id")).crossJoin(tenant_sk).crossJoin(platform_sk)
    _write_append(ags.dropDuplicates(["platform_ad_group_id"]), "gold.dim_ad_group")

    ag_map = _read_postgres(spark, "SELECT ad_group_sk, platform_ad_group_id FROM gold.dim_ad_group WHERE is_current = true")

    # 4. Ad (with Metadata)
    creatives = _read_hudi(spark, silver_base_path, "ad_creatives").select(
        F.col("id").cast("string").alias("creative_id"),
        F.col("body").alias("meta_body_text"),
        F.col("title").alias("meta_headline"),
        F.col("thumbnail_url").alias("preview_url"),
        F.col("call_to_action_type").alias("meta_call_to_action"),
    )
    ads_raw = _read_hudi(spark, silver_base_path, "ads").select(
        F.col("id").cast("string").alias("platform_ad_id"),
        F.col("adset_id").cast("string").alias("platform_ad_group_id"),
        F.col("campaign_id").cast("string").alias("platform_campaign_id"),
        F.col("account_id").cast("string").alias("platform_account_id"),
        F.col("name").alias("ad_name"),
        F.col("creative.id").alias("creative_id"),
    )
    ads = ads_raw.join(creatives, "creative_id", "left").join(acc_map, "platform_account_id").join(camp_map, "platform_campaign_id").join(ag_map, "platform_ad_group_id")
    _write_append(_now_cols(ads).crossJoin(tenant_sk).crossJoin(platform_sk), "gold.dim_ad")

def load_fact_ad_daily(spark, silver_base_path: str, start_sk=None, end_sk=None) -> None:
    print("Running Phase 4: Fact Ad Daily...")
    insights = _read_hudi(spark, silver_base_path, "ads_insights")
    
    df = insights.select(
        F.col("ad_id").alias("platform_ad_id"),
        F.date_format(F.to_date("date_start"), "yyyyMMdd").cast("int").alias("date_sk"),
        F.col("impressions").cast("long"),
        F.col("clicks").cast("long"),
        F.col("spend").cast("decimal(18,6)").alias("spend_local"),
        _extract_sum("actions").cast("decimal(18,6)").alias("conversions"),
        _extract_action("actions", "purchase").cast("decimal(18,6)").alias("meta_purchases"),
        _extract_action("actions", "lead").cast("decimal(18,6)").alias("meta_leads"),
        _extract_sum("video_play_actions").cast("decimal(18,6)").alias("video_views"),
    )

    if start_sk and end_sk:
        df = df.where((F.col("date_sk") >= start_sk) & (F.col("date_sk") <= end_sk))
        execute_sql(spark, f"DELETE FROM gold.fact_ad_daily_performance WHERE date_sk BETWEEN {start_sk} AND {end_sk}")
    else:
        execute_sql(spark, "TRUNCATE TABLE gold.fact_ad_daily_performance")

    dim_ad = _read_postgres(spark, "SELECT ad_sk, ad_account_sk, campaign_sk, ad_group_sk, tenant_sk, platform_sk, platform_ad_id FROM gold.dim_ad WHERE is_current=true")
    fact = df.join(dim_ad, "platform_ad_id").select(
        "tenant_sk", "platform_sk", "date_sk", "ad_account_sk", "campaign_sk", "ad_group_sk", "ad_sk",
        "impressions", "clicks", "spend_local", "conversions", "meta_purchases", "meta_leads", "video_views"
    ).withColumn("created_at", F.current_timestamp()).withColumn("updated_at", F.current_timestamp())

    _write_append(fact, "gold.fact_ad_daily_performance")

def load_fact_device(spark, silver_base_path: str, start_sk=None, end_sk=None) -> None:
    print("Running Phase 6: Fact Device...")
    dev = _read_hudi(spark, silver_base_path, "ads_insights_delivery_device")
    
    df = dev.select(
        F.col("ad_id").alias("platform_ad_id"),
        F.date_format(F.to_date("date_start"), "yyyyMMdd").cast("int").alias("date_sk"),
        F.col("impression_device").alias("device_type"),
        F.col("impressions").cast("long"),
        F.col("spend").cast("decimal(18,6)").alias("spend_local"),
        _extract_action("actions", "purchase").cast("decimal(18,6)").alias("meta_purchases"),
        _extract_sum("video_play_actions").cast("decimal(18,6)").alias("video_views"),
    )

    if start_sk and end_sk:
        df = df.where((F.col("date_sk") >= start_sk) & (F.col("date_sk") <= end_sk))
        execute_sql(spark, f"DELETE FROM gold.fact_ad_group_daily_device_performance WHERE date_sk BETWEEN {start_sk} AND {end_sk}")

    dim_ad = _read_postgres(spark, "SELECT ad_group_sk, tenant_sk, platform_sk, platform_ad_id FROM gold.dim_ad WHERE is_current=true")
    fact = df.join(dim_ad, "platform_ad_id").groupBy(
        "tenant_sk", "platform_sk", "date_sk", "ad_group_sk", "device_type"
    ).agg(
        F.sum("impressions").alias("impressions"),
        F.sum("spend_local").alias("spend_local"),
        F.sum("meta_purchases").alias("meta_purchases"),
        F.sum("video_views").alias("video_views")
    ).withColumn("created_at", F.current_timestamp()).withColumn("updated_at", F.current_timestamp())

    _write_append(fact, "gold.fact_ad_group_daily_device_performance")

# -- Main ----------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--silver-hudi-base-path", required=True)
    parser.add_argument("--s3-endpoint-url", required=True)
    parser.add_argument("--s3-access-key", required=True)
    parser.add_argument("--s3-secret-key", required=True)
    parser.add_argument("--rds-host", required=True)
    parser.add_argument("--rds-port", default="5432")
    parser.add_argument("--rds-db", required=True)
    parser.add_argument("--rds-user", required=True)
    parser.add_argument("--rds-password", required=True)
    parser.add_argument("--source-start-date", default=None)
    parser.add_argument("--source-end-date", default=None)
    args = parser.parse_args()

    os.environ["RDS_HOST"] = args.rds_host
    os.environ["RDS_PORT"] = args.rds_port
    os.environ["RDS_DB"] = args.rds_db
    os.environ["RDS_USER"] = args.rds_user
    os.environ["RDS_PASSWORD"] = args.rds_password
    os.environ["SPARK_S3_ACCESS_KEY"] = args.s3_access_key
    os.environ["SPARK_S3_SECRET_KEY"] = args.s3_secret_key
    os.environ["S3_ENDPOINT_URL"] = args.s3_endpoint_url

    spark = get_spark_session("Silver_to_Gold_ETL")
    
    start_sk = int(args.source_start_date.replace("-", "")) if args.source_start_date else None
    end_sk = int(args.source_end_date.replace("-", "")) if args.source_end_date else None

    try:
        load_dimensions(spark, args.silver_hudi_base_path)
        load_fact_ad_daily(spark, args.silver_hudi_base_path, start_sk, end_sk)
        load_fact_device(spark, args.silver_hudi_base_path, start_sk, end_sk)
        print("Pipeline Completed Successfully.")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
