# Setup Guide

This guide covers both local development (Docker) and AWS production deployment.

---

## Local Development (Docker Compose)

### Prerequisites

| Requirement | Version |
|---|---|
| Docker Desktop | 24+ |
| Docker Compose | V2 (bundled with Docker Desktop) |
| Hudi JAR | `hudi-spark3.3-bundle_2.12-0.14.1.jar` |

You must obtain the Hudi JAR separately and place it at:

```
<repo-root>/hudi_migration_workspace/jars/hudi-spark3.3-bundle_2.12-0.14.1.jar
```

The Glue container mounts the entire repo root at `/home/glue_user/workspace/`, so the JAR will be accessible inside the container at the path used by the `spark-submit` commands.

Download from the [Apache Hudi releases page](https://hudi.apache.org/docs/latest/quick-start-guide) or Maven Central:
```
groupId: org.apache.hudi
artifactId: hudi-spark3.3-bundle_2.12
version: 0.14.1
```

---

### Step 1: Start the Stack

```bash
docker compose up -d
```

This starts three services:

| Service | Description | Ports |
|---|---|---|
| `glue-spark` | AWS Glue 4.0 image with PySpark + Jupyter | 8888 (Jupyter), 4040 (Spark UI) |
| `minio` | S3-compatible object storage | 9000 (API), 9001 (Console) |
| `postgres` | PostgreSQL 16 (Gold layer) | 5434 (mapped from 5432) |

The PostgreSQL container auto-initializes the Gold schema on first startup using `sql/init_gold_schema.sql` (mounted into `/docker-entrypoint-initdb.d/`).

---

### Step 2: Verify PostgreSQL Schema

```bash
docker exec -it postgres psql -U pipeline_user -d meta_ads_gold -c "\dn"
```

You should see the `gold` schema. To list all tables:

```bash
docker exec -it postgres psql -U pipeline_user -d meta_ads_gold -c "\dt gold.*"
```

---

### Step 3: Create MinIO Buckets

Open the MinIO console at `http://localhost:9001` (user: `minio`, password: `minio123`) and create a bucket named `meta-ads-pipeline`, or use the CLI:

```bash
docker exec -it minio mc alias set local http://localhost:9000 minio minio123
docker exec -it minio mc mb local/meta-ads-pipeline
```

---

### Step 4: Place Bronze Data

Upload your Airbyte-exported Parquet files into:

```
s3://meta-ads-pipeline/bronze/<stream_name>/
```

Example streams: `insights`, `insights_breakdown`, `ads`, `ad_creatives`, `adsets`, `campaigns`, `ad_account`.

---

### Step 5: Run Bronze → Silver

Process all streams:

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

To process a single stream:

```bash
  ... --STREAM insights ...
```

---

### Step 6: Run Silver → Gold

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

### Step 7: Verify Gold Data

```bash
docker exec -it postgres psql -U pipeline_user -d meta_ads_gold \
  -c "SELECT COUNT(*) FROM gold.fact_ad_daily_performance;"
```

---

## Resetting the Environment

To reset MinIO data and the PostgreSQL volume (triggers schema re-initialization):

```bash
docker compose down -v
docker compose up -d
```

---

## AWS Production Deployment

### Prerequisites

- AWS account with Glue, S3, and RDS (or Aurora PostgreSQL) access
- VPC with Glue connection to RDS
- IAM role for Glue with S3 read/write access

### Step 1: Initialize RDS Schema

Connect to your RDS instance and run the DDL:

```bash
psql -h <rds-endpoint> -U pipeline_user -d meta_ads_gold -f sql/init_gold_schema.sql
```

### Step 2: Upload ETL Scripts to S3

```bash
aws s3 cp etl/bronze_to_silver_etl_hudi.py s3://<your-glue-scripts-bucket>/
aws s3 cp etl/silver_to_gold_etl_hudi.py s3://<your-glue-scripts-bucket>/
```

### Step 3: Create Glue Jobs

Create two AWS Glue 4.0 jobs (via Console or CloudFormation):

**Job 1: bronze-to-silver**
- Script location: `s3://<your-glue-scripts-bucket>/bronze_to_silver_etl_hudi.py`
- Glue version: 4.0
- Worker type: G.2X (recommended)
- Extra JARs: `s3://<your-jars-bucket>/hudi-spark3.3-bundle_2.12-0.14.1.jar`
- Job parameters:
  - `--STREAM`: `all`
  - `--BRONZE_BUCKET`: `s3a://<your-bronze-bucket>/bronze`
  - `--HUDI_BASE_PATH`: `s3a://<your-silver-bucket>/silver_hudi`

**Job 2: silver-to-gold**
- Script location: `s3://<your-glue-scripts-bucket>/silver_to_gold_etl_hudi.py`
- Glue version: 4.0
- Extra JARs: `s3://<your-jars-bucket>/hudi-spark3.3-bundle_2.12-0.14.1.jar`
- Additional Python modules: `org.postgresql:postgresql:42.5.4` (via `--extra-packages`)
- Job parameters:
  - `--silver-hudi-base-path`: `s3a://<your-silver-bucket>/silver_hudi`
  - `--rds-host`: `<rds-endpoint>`
  - `--rds-db`: `meta_ads_gold`
  - `--rds-user` / `--rds-password`: Use AWS Secrets Manager reference

### Step 4: Schedule with Glue Workflow

Create a Glue Workflow that chains Job 1 → Job 2. Set a daily trigger.

Alternatively, use AWS Step Functions with a state machine:

```
[Bronze→Silver Job] → [Wait for completion] → [Silver→Gold Job]
```

### Security Notes

- Store database credentials in **AWS Secrets Manager**, not as Glue job parameters in plaintext.
- Restrict the Glue IAM role to only the required S3 bucket paths.
- Enable VPC endpoints for S3 to avoid data egress charges.
- RDS security group should allow inbound PostgreSQL only from the Glue subnet CIDR.

---

## Connecting BI Tools

Connect any JDBC-compatible BI tool directly to the Gold layer:

| Setting | Value |
|---|---|
| Host | RDS endpoint (or `localhost` for local) |
| Port | `5432` (RDS) / `5434` (local Docker) |
| Database | `meta_ads_gold` |
| Schema | `gold` |
| User | `pipeline_user` |

Recommended starting tables for dashboards:
- `gold.fact_ad_daily_performance` — main performance metrics
- `gold.dim_ad`, `gold.dim_campaign`, `gold.dim_ad_account` — dimension lookup
- `gold.fact_ad_group_daily_performance_consolidated` — geo and funnel analysis
