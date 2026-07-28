"""
Local medallion runner — pure Python (pandas), no Spark/Java required.

This mirrors the exact Bronze -> Silver -> Gold logic implemented with PySpark + Delta in
`src/databricks/notebooks/`, so you can validate the data flow on a laptop and inspect the
outputs before deploying to Azure Databricks.

Outputs are written as Parquet under ./_lakehouse/<layer>/<table>.

Run:  python src/local/run_local_pipeline.py
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data" / "sample"
LAKE = ROOT / "_lakehouse"


def _write(df: pd.DataFrame, layer: str, table: str) -> None:
    out = LAKE / layer
    out.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out / f"{table}.parquet", index=False)


# ---------------------------------------------------------------- Bronze
def bronze() -> dict[str, pd.DataFrame]:
    tables = {}
    for entity in ("customers", "orders", "products"):
        df = pd.read_csv(DATA / f"{entity}.csv")
        df["_ingested_at"] = pd.Timestamp.now("UTC")
        df["_source_file"] = f"{entity}.csv"
        _write(df, "bronze", entity)
        tables[entity] = df
    print(f"🥉 bronze: {len(tables['orders'])} orders, "
          f"{len(tables['customers'])} customers, {len(tables['products'])} products")
    return tables


# ---------------------------------------------------------------- Silver
def silver(bronze_tables: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    customers = (
        bronze_tables["customers"]
        .drop_duplicates("customer_id")
        .assign(
            email=lambda d: d["email"].str.strip().str.lower(),
            full_name=lambda d: d["first_name"] + " " + d["last_name"],
            signup_date=lambda d: pd.to_datetime(d["signup_date"]).dt.date,
        )[["customer_id", "first_name", "last_name", "full_name",
           "email", "country", "signup_date"]]
    )

    products = (
        bronze_tables["products"]
        .drop_duplicates("product_id")
        .assign(
            cost_amount=lambda d: (d["cost_cents"] / 100).round(2),
            list_price_amount=lambda d: (d["price_cents"] / 100).round(2),
        )[["product_id", "product_name", "category", "cost_amount", "list_price_amount"]]
    )

    orders = (
        bronze_tables["orders"]
        .drop_duplicates("order_id")
        .query("status == 'completed' and quantity > 0")
        .assign(
            unit_price=lambda d: (d["unit_price_cents"] / 100).round(2),
            order_amount=lambda d: (d["unit_price_cents"] / 100 * d["quantity"]).round(2),
            order_date=lambda d: pd.to_datetime(d["order_date"]).dt.date,
        )[["order_id", "customer_id", "product_id", "order_date",
           "quantity", "unit_price", "order_amount", "status"]]
    )

    for name, df in {"customers": customers, "products": products, "orders": orders}.items():
        _write(df, "silver", name)
    print(f"🥈 silver: {len(orders)} valid orders after cleansing "
          f"(dropped cancelled/returned)")
    return {"customers": customers, "products": products, "orders": orders}


# ---------------------------------------------------------------- Gold
def gold(silver_tables: dict[str, pd.DataFrame]) -> None:
    customers, products, orders = (
        silver_tables["customers"], silver_tables["products"], silver_tables["orders"]
    )

    dim_customers = customers[["customer_id", "full_name", "email", "country", "signup_date"]]
    dim_products = products.assign(
        unit_margin_amount=lambda d: (d["list_price_amount"] - d["cost_amount"]).round(2)
    )

    fct_orders = (
        orders.merge(products[["product_id", "cost_amount"]], on="product_id", how="left")
        .assign(
            gross_margin_amount=lambda d:
                ((d["unit_price"] - d["cost_amount"]) * d["quantity"]).round(2)
        )[["order_id", "customer_id", "product_id", "order_date",
           "quantity", "unit_price", "order_amount", "gross_margin_amount"]]
    )

    daily_revenue = (
        fct_orders.groupby("order_date", as_index=False)
        .agg(orders_count=("order_id", "nunique"),
             units_sold=("quantity", "sum"),
             revenue_amount=("order_amount", "sum"),
             gross_margin_amount=("gross_margin_amount", "sum"))
        .round({"revenue_amount": 2, "gross_margin_amount": 2})
        .sort_values("order_date")
    )

    for name, df in {
        "dim_customers": dim_customers, "dim_products": dim_products,
        "fct_orders": fct_orders, "daily_revenue": daily_revenue,
    }.items():
        _write(df, "gold", name)

    top = (
        fct_orders.merge(dim_customers[["customer_id", "country"]], on="customer_id")
        .groupby("country")["order_amount"].sum().sort_values(ascending=False)
    )
    print("🥇 gold  : fct_orders + dim_customers + dim_products + daily_revenue")
    print(f"Top country by revenue: {top.index[0]}")


def main() -> None:
    b = bronze()
    s = silver(b)
    gold(s)
    print(f"\n✅ Lakehouse written under {LAKE}")


if __name__ == "__main__":
    main()
