# Architecture: Meta Ads Medallion Pipeline

## Overview

This pipeline implements the **Medallion (Lakehouse) Architecture** — a multi-layer data pattern that progressively refines raw data into analytics-ready structures.

```
Airbyte (Meta Ads API)
        │
        │  Parquet / JSON files
        ▼
┌───────────────────────────────────────────────────┐
│                    BRONZE LAYER                    │
│  Storage: AWS S3 (or MinIO in dev)                │
│  Format:  Raw Parquet/JSON — never modified       │
│  Path:    s3://…/bronze/<stream>/                 │
└─────────────────────┬─────────────────────────────┘
                      │
           bronze_to_silver_etl_hudi.py
           (AWS Glue PySpark job)
                      │
┌─────────────────────▼─────────────────────────────┐
│                    SILVER LAYER                    │
│  Storage: Apache Hudi (Copy-on-Write) on S3       │
│  Format:  Parquet with Hudi metadata              │
│  Path:    s3://…/silver_hudi/<stream>/            │
└─────────────────────┬─────────────────────────────┘
                      │
           silver_to_gold_etl_hudi.py
           (AWS Glue PySpark job)
                      │
┌─────────────────────▼─────────────────────────────┐
│                     GOLD LAYER                     │
│  Storage: PostgreSQL 16 (AWS RDS or local)        │
│  Schema:  gold.*                                  │
│  Design:  Star Schema (Kimball)                   │
└───────────────────────────────────────────────────┘
```

---

## Bronze Layer

**Purpose:** Preserve raw data exactly as received from Airbyte. No transformations.

**Key streams ingested:**

| Stream | Description |
|---|---|
| `insights` | Daily performance metrics (impressions, clicks, spend) |
| `insights_breakdown` | Performance broken down by age, gender, country, device, etc. |
| `ads` | Ad metadata |
| `ad_creatives` | Creative metadata (body, headline, preview URL, call-to-action) |
| `ad_creatives_from_ads` | Creative IDs linked via ad records |
| `adsets` | Ad sets / ad groups with targeting and budget |
| `campaigns` | Campaign metadata |
| `ad_account` | Account information |
| `activities` | Ad activity log |

**Manifest tracking:** Each stream has a JSONL manifest file at `s3://…/bronze/_manifest/<stream>.jsonl`. The Bronze→Silver job appends processed file paths here to implement **exactly-once** file processing without a metastore.

---

## Silver Layer

**Purpose:** Clean, typed, and deduplicated data suitable for analytical queries.

**Processing steps in `bronze_to_silver_etl_hudi.py`:**

1. **Manifest check** — Skip already-processed S3 files using the JSONL manifest.
2. **Schema casting** — All string columns cast to proper types (dates → `DateType`, amounts → `DecimalType(18,6)`, counts → `LongType`).
3. **Deduplication** — Uses Hudi's upsert operation with stream-specific record keys (e.g., `ad_id + date_start` for insights). Ensures idempotency.
4. **Partition pruning** — Hudi tables partitioned by `_hoodie_partition_path` for efficient time-range reads downstream.
5. **Manifest update** — Appends newly processed file paths to the S3 manifest.

**Hudi configuration:**
- Table type: `COPY_ON_WRITE` — simpler reads, compaction happens at write time
- Operation: `upsert` for most streams; `insert` for reference data (accounts, creatives)
- Precombine field: `updated_time` or `_ab_cdc_updated_at` when available

---

## Gold Layer

**Purpose:** BI-ready star schema. Optimized for aggregation queries from dashboards and reporting tools.

**Design:** Kimball-style star schema. Dimension tables use surrogate keys (`_sk` suffix) with natural keys preserved. Slowly Changing Dimensions (SCD Type 2) are implemented on key dimensions using `effective_from`, `effective_to`, and `is_current` columns.

### Schema Diagram

```
                        ┌──────────────┐
                        │  dim_tenant  │
                        └──────┬───────┘
                               │
                        ┌──────▼───────┐
                        │ dim_platform │
                        └──────┬───────┘
                               │
          ┌────────────────────┼────────────────────┐
          │                    │                    │
   ┌──────▼───────┐   ┌────────▼──────┐   ┌────────▼──────┐
   │dim_ad_account│   │ dim_campaign  │   │  dim_ad_group │
   └──────┬───────┘   └────────┬──────┘   └────────┬──────┘
          │                    │                    │
          └────────────────────┼────────────────────┘
                               │
                        ┌──────▼───────┐
                        │    dim_ad    │
                        └──────┬───────┘
                               │
         ┌─────────────────────┼──────────────────────┐
         │                     │                      │
┌────────▼────────┐  ┌─────────▼──────────┐  ┌───────▼────────────┐
│fact_ad_daily_   │  │fact_ad_group_daily_ │  │fact_ad_group_daily_│
│performance      │  │performance_consoli- │  │device_performance  │
│                 │  │dated (w/ dim_geo)   │  │                    │
└─────────────────┘  └────────────────────┘  └────────────────────┘
         │
  ┌──────▼──────┐
  │  dim_date   │
  └─────────────┘
```

### Dimension Tables

#### `gold.dim_ad`
SCD Type 2 dimension for individual ads. Includes creative metadata sourced from `ad_creatives`.

| Column | Description |
|---|---|
| `ad_sk` | Surrogate key (sequence) |
| `platform_ad_id` | Native Meta ad ID |
| `ad_name`, `ad_status` | Current ad state |
| `meta_body_text` | Ad copy body |
| `meta_headline` | Ad headline |
| `meta_link_url` | Destination URL |
| `meta_call_to_action` | CTA button type |
| `meta_creative_type` | Creative format |
| `preview_url` | Meta-generated preview link |
| `effective_from/to`, `is_current` | SCD Type 2 validity window |

#### `gold.dim_campaign`
Campaign with budget, objective, and bid strategy.

| Column | Description |
|---|---|
| `platform_campaign_id` | Native Meta campaign ID |
| `objective` / `campaign_objective` | Campaign goal |
| `meta_bid_strategy` | Bid strategy (LOWEST_COST, etc.) |
| `buying_type` | AUCTION or RESERVED |
| `daily_budget_local` / `lifetime_budget_local` | Budget in account currency |
| `start_date` / `end_date` | Campaign schedule |

#### `gold.dim_ad_group`
Ad set / ad group with targeting configuration.

| Column | Description |
|---|---|
| `meta_targeting_age_min/max` | Age targeting range |
| `meta_targeting_geo_json` | Geographic targeting (JSON) |
| `meta_optimization_goal` | Delivery optimization objective |
| `meta_attribution_setting` | Attribution window |
| `meta_destination_type` | Traffic destination |
| `daily_budget_local` | Ad set daily budget |

#### `gold.dim_geo`
Dynamically discovered geographic dimension. Normalized from `country` and `region` fields in the insights breakdown stream.

#### `gold.dim_date` / `gold.dim_hour`
Standard calendar dimensions with year, quarter, month, day, weekend flag, and hour-of-day.

### Fact Tables

#### `gold.fact_ad_daily_performance`
Primary performance fact at **Ad × Day** granularity. One row per ad per date.

Key metrics: `impressions`, `clicks`, `reach`, `frequency`, `spend_local`, `conversions`, `meta_purchases`, `meta_leads`, `meta_add_to_carts`, `meta_initiate_checkouts`, `video_views`, `outbound_clicks`.

#### `gold.fact_ad_group_daily_performance_consolidated`
Performance at **Ad Group × Day**, with an optional `geo_sk` foreign key. Uses a `reporting_scope` discriminator (`TOTAL` or `GEO`) to store both aggregate and geo-split rows in the same table.

Additional columns: `meta_purchase_value_usd` for revenue tracking.

#### `gold.fact_ad_group_daily_device_performance`
Performance at **Ad Group × Day × Device** granularity. Enables device-level budget pacing and CPA analysis.

### ETL Audit Log

#### `gold.etl_load_log`
Every ETL run writes a row per phase (Bronze→Silver, Silver→Gold) with status, row counts, and timestamps. Enables incremental reprocessing and SLA monitoring.

---

## Processing Phases (Silver → Gold)

The `silver_to_gold_etl_hudi.py` script executes in four phases:

| Phase | Description |
|---|---|
| **Phase 3** | Dimension extraction — upserts `dim_ad_account`, `dim_campaign`, `dim_ad_group`, `dim_ad` (with SCD logic) |
| **Phase 4** | Geo dimension discovery — scans `insights_breakdown` stream, normalizes country/region combos into `dim_geo` |
| **Phase 5** | Fact population — aggregates metrics from `insights` and `insights_breakdown` into all three fact tables; unpacks nested Meta action arrays for conversion metrics |
| **Phase 6** | ETL audit logging — writes run metadata to `gold.etl_load_log` |

---

## Key Design Decisions

**Why Apache Hudi?**
Hudi's upsert semantics eliminate duplicate rows without requiring a full table scan on each load. This is critical for Meta Ads data, where the same date/ad combination may be sent multiple times as conversions are attributed retroactively.

**Why Copy-on-Write (not Merge-on-Read)?**
Read-heavy analytics workloads benefit from COW's single-version Parquet files. The Silver layer is written infrequently (once per pipeline run) but queried frequently by the Gold job.

**Why a separate manifest vs. Hudi's native incremental reads?**
The manifest approach (JSONL in S3) works without a Hive Metastore or Glue Catalog. It makes the pipeline portable to environments where catalog registration is unavailable.

**Why star schema in PostgreSQL?**
PostgreSQL's query planner handles star-schema joins efficiently. The Gold layer is primarily queried by BI tools (Metabase, Tableau, Looker Studio) via JDBC — a relational store with indexing is more practical than a Hudi table for this access pattern.
