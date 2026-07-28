# Azure Lakehouse Platform — Modern Data Engineering on Azure

[![CI](https://github.com/tiberiofavaretto/azure-lakehouse-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/tiberiofavaretto/azure-lakehouse-platform/actions/workflows/ci.yml)
[![Terraform](https://img.shields.io/badge/IaC-Terraform-7B42BC?logo=terraform&logoColor=white)](https://www.terraform.io/)
[![Databricks](https://img.shields.io/badge/Databricks-Delta%20Lake-FF3621?logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Azure](https://img.shields.io/badge/Cloud-Microsoft%20Azure-0078D4?logo=microsoftazure&logoColor=white)](https://azure.microsoft.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

An end-to-end **Lakehouse** reference implementation on Azure that ingests raw retail data and
refines it through the **Medallion architecture** (Bronze → Silver → Gold) using Delta Lake.
It ships with **Infrastructure as Code** (Terraform), **PySpark** transformation notebooks, an
**Azure Data Factory** orchestration pipeline, CI, and a pure-Python **local runner** so the whole
medallion flow can be executed on a laptop — no Azure subscription or Spark/Java required to see it work.

---

## 🏗️ Architecture

```mermaid
flowchart LR
    SRC[(Source systems<br/>CSV / API / DB)] -->|ADF Copy| ADLS

    subgraph Azure["Azure"]
        subgraph ADLS["ADLS Gen2 — Delta Lakehouse"]
            B[["🥉 Bronze<br/>raw, append-only"]]
            S[["🥈 Silver<br/>cleaned, conformed"]]
            G[["🥇 Gold<br/>star schema / marts"]]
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

## 🎯 What this project demonstrates

| Capability | Where |
|-----------|-------|
| **Medallion / Delta Lake** | `src/databricks/notebooks/0{1,2,3}_*.py` |
| **Idempotent MERGE upserts** | Silver & Gold notebooks (Delta `MERGE`) |
| **Infrastructure as Code** | `infra/terraform/` (Storage, Databricks, Key Vault, ADF) |
| **Secret management** | Key Vault + Databricks secret scope (no creds in code) |
| **Orchestration** | `src/adf/pipeline/pl_medallion.json` |
| **CI** | `terraform fmt/validate` + notebook lint in GitHub Actions |
| **Runs locally** | `src/local/run_local_pipeline.py` (pure-Python, no cloud) |

## 🚀 Run it locally (no Azure needed)

The same Bronze → Silver → Gold logic implemented in the PySpark notebooks is mirrored in a
pure-Python (pandas) runner, so it executes anywhere against the sample data in `data/sample/`.

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python src/local/run_local_pipeline.py
```

Output (Parquet tables written under `./_lakehouse/`):

```
🥉 bronze: 30 orders, 12 customers, 10 products
🥈 silver: 27 valid orders after cleansing (dropped cancelled/returned)
🥇 gold  : fct_orders + dim_customers + dim_products + daily_revenue
Top country by revenue: Japan
```

## ☁️ Deploy to Azure

```bash
cd infra/terraform
terraform init
terraform plan  -var "prefix=retaildev" -var "location=westeurope"
terraform apply -var "prefix=retaildev" -var "location=westeurope"
```

Terraform provisions:

- **ADLS Gen2** storage account with `bronze` / `silver` / `gold` containers (HNS enabled)
- **Azure Databricks** workspace
- **Key Vault** for secrets, wired to a Databricks secret scope
- **Azure Data Factory** with a linked service to Databricks

Then import the notebooks under `src/databricks/notebooks/` and trigger the ADF pipeline
`src/adf/pipeline/pl_medallion.json`.

## 📁 Repository layout

```
infra/terraform/           IaC: ADLS, Databricks, Key Vault, ADF
src/
  databricks/notebooks/    01_bronze_ingest · 02_silver_clean · 03_gold_marts
  databricks/jobs/         Databricks multi-task Job definition (JSON)
  adf/pipeline/            pl_medallion.json (ADF orchestration)
  local/run_local_pipeline.py   Local PySpark runner of the whole medallion
data/sample/               customers.csv · orders.csv · products.csv
docs/architecture.md       Design decisions & data contracts
```

## 🔒 Security notes

- No secrets in source. Credentials flow through **Key Vault** → Databricks **secret scope**.
- Storage uses **Hierarchical Namespace** + RBAC; access via **Managed Identity** in the cloud path.
- Terraform state should live in a remote backend (Azure Storage) in real deployments.

---

_Built by [Tiberio Favaretto](https://github.com/tiberiofavaretto) — Data Engineer._
