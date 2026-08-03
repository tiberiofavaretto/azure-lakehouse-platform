# azure-lakehouse-platform

[![CI](https://github.com/tiberiofavaretto/azure-lakehouse-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/tiberiofavaretto/azure-lakehouse-platform/actions/workflows/ci.yml)

A reference implementation of a Medallion lakehouse on Azure: raw retail data lands in Bronze, gets
cleaned and conformed in Silver, and is modeled into a Gold star schema on Delta Lake. It covers the
pieces I actually work with day to day — Databricks/PySpark for the transforms, Terraform for the
infrastructure, and Data Factory for orchestration.

Two things I wanted out of this repo: the cloud code should be realistic (not toy snippets), and you
should be able to see the logic run without an Azure subscription. So the Bronze→Silver→Gold steps
also have a plain-Python (pandas) runner that reproduces them locally.

## Architecture

```mermaid
flowchart LR
    SRC[(Source systems<br/>CSV / API / DB)] -->|ADF Copy| ADLS

    subgraph Azure["Azure"]
        subgraph ADLS["ADLS Gen2 - Delta Lakehouse"]
            B[["Bronze<br/>raw, append-only"]]
            S[["Silver<br/>cleaned, conformed"]]
            G[["Gold<br/>star schema / marts"]]
        end
        ADF{{Azure Data Factory<br/>orchestration}}
        DBX[Azure Databricks<br/>PySpark + Delta]
        KV[[Key Vault<br/>secrets]]
    end

    ADF --> DBX
    DBX --> B --> S --> G
    G --> PBI[Power BI / Analytics]
    KV -.credentials.-> DBX
    KV -.credentials.-> ADF
```

## Running the medallion locally (no Azure needed)

The PySpark notebooks are the real thing; for a quick look without a cluster, the same
Bronze→Silver→Gold logic is mirrored in `src/local/run_local_pipeline.py` using pandas, against the
sample data in `data/sample/`.

```bash
python -m venv .venv && source .venv/bin/activate    # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python src/local/run_local_pipeline.py
```

It writes Parquet tables under `./_lakehouse/` and prints a short summary:

```
bronze: 30 orders, 12 customers, 10 products
silver: 27 valid orders after cleansing (dropped cancelled/returned)
gold  : fct_orders + dim_customers + dim_products + daily_revenue
```

## Deploying to Azure

```bash
cd infra/terraform
terraform init
terraform apply -var "prefix=retaildev" -var "location=westeurope"
```

Terraform provisions an ADLS Gen2 account (HNS on, with `bronze`/`silver`/`gold`/`landing`
containers), a Databricks workspace, a Key Vault, and a Data Factory with a managed identity that
can read/write the lake. From there you import the notebooks under `src/databricks/notebooks/` and
run the pipeline in `src/adf/pipeline/pl_medallion.json`, which chains the three notebooks.

## Design decisions

- **Idempotent Silver.** Silver upserts with a Delta `MERGE` keyed on the business key, so
  re-running a load (retry or backfill) never creates duplicates. That's the main reason to prefer
  Delta over plain Parquet here.
- **The local runner is pandas on purpose.** Running Spark locally needs Java and a fair bit of
  setup; the point of the runner is to let anyone read and verify the logic in seconds. The
  production path is the PySpark + Delta notebooks.
- **No secrets in code.** Credentials flow through Key Vault into a Databricks secret scope; in the
  cloud path storage access uses the Data Factory managed identity, not account keys.
- **State.** For a real deployment the Terraform state belongs in a remote backend (Azure Storage)
  with locking — the repo uses local state to keep the demo simple.

## Layout

```
infra/terraform/         ADLS, Databricks, Key Vault, Data Factory
src/
  databricks/notebooks/  01_bronze_ingest · 02_silver_clean · 03_gold_marts (PySpark + Delta)
  databricks/jobs/        multi-task Databricks job (JSON)
  adf/pipeline/           pl_medallion.json
  local/                  run_local_pipeline.py (pandas mirror of the medallion)
data/sample/             customers.csv · orders.csv · products.csv
docs/architecture.md     data contracts and the reasoning above, in more detail
```
