#!/usr/bin/env python3
"""Run Moonstone Phase 3 Spark processing locally."""

from __future__ import annotations

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
BRONZE = REPO_ROOT / "bronze"
SILVER = REPO_ROOT / "silver"
GOLD = REPO_ROOT / "gold"

sys.path.insert(0, str(REPO_ROOT / "phase3"))

import spark_transformations as st  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402


def main() -> None:
    for folder in (SILVER, GOLD):
        folder.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder.appName("Moonstone_Phase3_Spark_Processing")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    bronze = str(BRONZE)
    departments_clean = st.clean_departments(st.read_bronze_table(spark, bronze, "departments"))
    aisles_clean = st.clean_aisles(st.read_bronze_table(spark, bronze, "aisles"))
    products_clean = st.clean_products(st.read_bronze_table(spark, bronze, "products"))
    orders_clean = st.clean_orders(st.read_bronze_table(spark, bronze, "orders"))
    order_items_clean = st.clean_order_items(st.read_bronze_table(spark, bronze, "order_items"))

    departments_clean.write.mode("overwrite").parquet(str(SILVER / "departments_clean"))
    aisles_clean.write.mode("overwrite").parquet(str(SILVER / "aisles_clean"))
    products_clean.write.mode("overwrite").parquet(str(SILVER / "products_clean"))
    orders_clean.write.mode("overwrite").parquet(str(SILVER / "orders_clean"))
    order_items_clean.write.mode("overwrite").parquet(str(SILVER / "order_items_clean"))

    departments_clean.createOrReplaceTempView("departments_clean")
    products_clean.createOrReplaceTempView("products_clean")
    orders_clean.createOrReplaceTempView("orders_clean")
    order_items_clean.createOrReplaceTempView("order_items_clean")

    st.products_by_department_sql(spark).write.mode("overwrite").parquet(str(GOLD / "products_by_department"))
    st.department_kpi_sql(spark).write.mode("overwrite").parquet(str(GOLD / "department_tag_kpi"))
    st.order_period_kpi_sql(spark).write.mode("overwrite").parquet(str(GOLD / "order_period_kpi"))

    print("Phase 3 complete. Silver and gold outputs written.")
    spark.stop()


if __name__ == "__main__":
    main()
