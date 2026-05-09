# Meta Ads Medallion Pipeline

**Production-grade Meta Ads analytics pipeline** implementing a three-layer Medallion architecture: raw data ingestion via Airbyte → S3 Bronze → Apache Hudi Silver → PostgreSQL Gold Star Schema.

Built with PySpark on AWS Glue, this pipeline transforms raw Meta Ads API exports into a fully queryable star schema optimized for BI tools and reporting.

---

## Architecture Overview

```
Meta Ads API
     │
     ▼
 [Airbyte]
     │  (raw Parquet/JSON)
     ▼
┌─────────────────────────────┐
│  BRONZE  (S3 / MinIO)       │  Raw snapshots, immutable
│  s3://…/bronze/<stream>/    │
└─────────────┬───────────────┘
              │  bronze_to_silver_etl_hudi.py
              │  • Type casting & validation
              │  • Deduplication via Hudi upsert
              │  • S3 manifest (no reprocessing)
              ▼
┌─────────────────────────────┐
│  SILVER  (Apache Hudi / S3) │  ACID-compliant, deduplicated
│  s3://…/silver_hudi/        │
└─────────────┬───────────────┘
              │  silver_to_gold_etl_hudi.py
              │  • Dimension extraction (SCD Type 2)
              │  • Fact aggregation
              │  • Conversion metric unpacking
              ▼
┌─────────────────────────────┐
│  GOLD  (PostgreSQL)         │  Star schema, BI-ready
│  schema: gold               │
└─────────────────────────────┘
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the full schema diagram and design decisions.

---

## Repository Structure

```
meta-ads-medallion-pipeline/
├── docker-compose.yml              # Local dev: Glue/Spark + MinIO + PostgreSQL
├── etl/
│   ├── bronze_to_silver_etl_hudi.py   # AWS Glue job: Bronze → Silver (Hudi)
│   └── silver_to_gold_etl_hudi.py     # AWS Glue job: Silver → Gold (PostgreSQL)
├── sql/
│   └── init_gold_schema.sql           # PostgreSQL Gold layer DDL (full star schema)
└── docs/
    ├── ARCHITECTURE.md                # Schema diagrams & design notes
    ├── SETUP.md                       # End-to-end setup guide
    └── DOCKER_POSTGRES_SETUP.md       # Auto-init Postgres via Docker
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Ingestion | [Airbyte](https://airbyte.com/) (Meta Ads connector) |
| Raw Storage | AWS S3 / MinIO |
| Processing | Apache Spark (AWS Glue 4.0) + PySpark |
| Silver Storage | Apache Hudi 0.14 (Copy-on-Write) |
| Gold Storage | PostgreSQL 16 |
| Local Dev | Docker Compose |

---

## Gold Layer: Star Schema

### Dimension Tables

| Table | Description |
|---|---|
| `gold.dim_ad` | Ad metadata with creative details (body, headline, preview URL) |
| `gold.dim_ad_account` | Ad account hierarchy |
| `gold.dim_ad_group` | Ad set / ad group with targeting config |
| `gold.dim_campaign` | Campaign with objective, budget, bid strategy |
| `gold.dim_date` | Calendar dimension (year/quarter/month/day/weekend flag) |
| `gold.dim_hour` | Hour-of-day dimension |
| `gold.dim_geo` | Geographic dimension (country, region, city, DMA) |
| `gold.dim_platform` | Ad platform (Meta, etc.) |
| `gold.dim_tenant` | Multi-tenant dimension |

### Fact Tables

| Table | Granularity | Key Metrics |
|---|---|---|
| `gold.fact_ad_daily_performance` | Ad × Day | Impressions, clicks, spend, purchases, leads, video views |
| `gold.fact_ad_group_daily_performance_consolidated` | Ad Group × Day × Geo | Full conversion breakdown + ROAS metrics |
| `gold.fact_ad_group_daily_device_performance` | Ad Group × Day × Device | Device-split spend and conversions |

### Tracked Conversion Events

- `meta_purchases` — Purchase conversions
- `meta_leads` — Lead form submissions
- `meta_add_to_carts` — Add-to-cart events
- `meta_initiate_checkouts` — Checkout initiations
- `video_views` — Video view counts
- `outbound_clicks` — Off-platform click-throughs

---

## Quick Start (Local)

### Prerequisites

- Docker & Docker Compose
- Apache Hudi JAR: `hudi-spark3.3-bundle_2.12-0.14.1.jar`

### 1. Start the environment

```bash
docker compose up -d
```

This starts three services:
- **glue-spark** — AWS Glue 4.0 image with PySpark and Jupyter (port 8888)
- **minio** — S3-compatible object storage (API: 9000, Console: 9001)
- **postgres** — PostgreSQL 16 with the Gold schema pre-initialized (port 5434)

### 2. Run Bronze → Silver

```bash
docker exec -it glue-spark /home/glue_user/spark/bin/spark-submit \
  --jars /home/glue_user/workspace/hudi_migration_workspace/jars/hudi-spark3.3-bundle_2.12-0.14.1.jar \
  /home/glue_user/workspace/etl/bronze_to_silver_etl_hudi.py \
    --STREAM all \
    --BRONZE_BUCKET s3a://meta-ads-pipeline/bronze \
    --SILVER_BUCKET s3a://meta-ads-pipeline/silver \
    --HUDI_BASE_PATH s3a://meta-ads-pipeline/silver_hudi \
    --S3_ENDPOINT_URL http://minio:9000 \
    --SPARK_S3_ACCESS_KEY minio \
    --SPARK_S3_SECRET_KEY minio123
```

Use `--STREAM <stream_name>` to process a single stream (e.g. `insights`, `ads`).

### 3. Run Silver → Gold

```bash
docker exec -it glue-spark /home/glue_user/spark/bin/spark-submit \
  --jars /home/glue_user/workspace/hudi_migration_workspace/jars/hudi-spark3.3-bundle_2.12-0.14.1.jar \
  --packages org.postgresql:postgresql:42.5.4 \
  /home/glue_user/workspace/etl/silver_to_gold_etl_hudi.py \
    --silver-hudi-base-path s3a://meta-ads-pipeline/silver_hudi \
    --s3-endpoint-url http://minio:9000 \
    --s3-access-key minio \
    --s3-secret-key minio123 \
    --rds-host postgres \
    --rds-port 5432 \
    --rds-db meta_ads_gold \
    --rds-user pipeline_user \
    --rds-password pipeline_pass
```

---

## Configuration: Environment Variables

### Bronze → Silver (`bronze_to_silver_etl_hudi.py`)

| Variable | Default | Description |
|---|---|---|
| `BRONZE_BUCKET` | `s3a://bronze` | S3 path to raw Bronze data |
| `S3_ENDPOINT_URL` | — | Custom S3 endpoint (MinIO in dev) |
| `SPARK_S3_ACCESS_KEY` | — | S3 / MinIO access key |
| `SPARK_S3_SECRET_KEY` | — | S3 / MinIO secret key |

### Silver → Gold (`silver_to_gold_etl_hudi.py`)

| Variable | Default | Description |
|---|---|---|
| `RDS_HOST` | `localhost` | PostgreSQL host |
| `RDS_PORT` | `5432` | PostgreSQL port |
| `RDS_DB` | `meta_ads_gold` | Database name |
| `RDS_USER` | — | Database user |
| `RDS_PASSWORD` | — | Database password |
| `S3_ENDPOINT_URL` | — | Custom S3 endpoint |
| `SPARK_S3_ACCESS_KEY` | — | S3 access key |
| `SPARK_S3_SECRET_KEY` | — | S3 secret key |

---

## Production Deployment (AWS)

1. Upload `etl/bronze_to_silver_etl_hudi.py` and `etl/silver_to_gold_etl_hudi.py` to S3.
2. Create two AWS Glue jobs pointing to each script. Use Glue 4.0 (Spark 3.3).
3. Attach the Hudi bundle JAR via `--extra-jars` in the Glue job parameters.
4. Set environment variables via Glue job parameters or AWS Secrets Manager.
5. Set `RDS_HOST` to your RDS instance endpoint (must be accessible from the Glue VPC).
6. Run `sql/init_gold_schema.sql` against the target RDS instance once before the first run.
7. Schedule both jobs in sequence using AWS Glue Workflows or Step Functions.

---

## Documentation

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — Full schema diagram, data flow, and design rationale
- [docs/SETUP.md](docs/SETUP.md) — Detailed setup guide for local and AWS environments
- [docs/DOCKER_POSTGRES_SETUP.md](docs/DOCKER_POSTGRES_SETUP.md) — Automatic PostgreSQL schema initialization via Docker

---

## License

This project is released for reference and educational purposes. All credentials in this repository are local development defaults only.
