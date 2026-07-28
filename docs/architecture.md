# Architecture & Design Decisions

## Medallion (multi-hop) architecture

| Layer | Purpose | Materialization | Write pattern |
|-------|---------|-----------------|---------------|
| **Bronze** | Faithful copy of source + ingestion metadata (`_ingested_at`, `_source_file`) | Delta | Append-only |
| **Silver** | Cleansed, deduplicated, type-safe, business rules applied | Delta | Idempotent `MERGE` (upsert) |
| **Gold** | Dimensional model + aggregated marts for BI | Delta | Overwrite / incremental |

## Data contracts

**Silver `orders`** (post-cleansing):

| Column | Type | Rule |
|--------|------|------|
| order_id | long | unique, not null |
| customer_id | long | FK → customers |
| product_id | long | FK → products |
| order_date | date | not null |
| quantity | int | > 0 |
| unit_price | decimal(10,2) | ≥ 0 |
| order_amount | decimal(10,2) | = unit_price × quantity |
| status | string | only `completed` retained |

## Idempotency

Silver uses Delta `MERGE` keyed on the business key, so re-running the pipeline never creates
duplicates — critical for safe retries and backfills in ADF.

## Why these Azure services

- **ADLS Gen2 (HNS)** — cheap, hierarchical, the de-facto storage for a lakehouse.
- **Databricks + Delta** — ACID, time travel, `MERGE`, schema evolution, scalable Spark.
- **Data Factory** — managed orchestration, retries, monitoring, triggers.
- **Key Vault** — centralized secret management; no credentials in code or notebooks.

## Security & governance

- Managed Identity for ADF → Storage (`Storage Blob Data Contributor`), no keys.
- Secrets consumed by Databricks via a Key Vault-backed secret scope.
- RBAC on the storage account; TLS 1.2 enforced.
- Terraform state should be stored in a remote backend (Azure Storage) with locking.

## Local vs cloud parity

`src/local/run_local_pipeline.py` reproduces the exact Bronze→Silver→Gold transformations in
pandas so the logic can be reviewed and tested without provisioning Azure. The production path
runs the equivalent PySpark + Delta notebooks on Databricks.
