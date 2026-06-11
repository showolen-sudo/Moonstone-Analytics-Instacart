# Moonstone Analytics – Instacart Data Engineering Project

End-to-end data pipeline for Instacart market basket analysis using MySQL, PySpark, and a medallion architecture.

**Team repositories**
- Team (Phase 4): [kemboic/Moonstone-Analytics-Instacart](https://github.com/kemboic/Moonstone-Analytics-Instacart)
- This fork (Phase 3 + raw data): [showolen-sudo/Moonstone-Analytics-Instacart](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart)

**Team**
- Peter Otieno – Database & Schema Lead
- **[Nurudeen Showole](https://github.com/showolen-sudo)** – Processing & Spark Lead
- **[Collins Kemboi](https://github.com/kemboic)** – Pipeline & Governance Lead

## Project Phases

| Phase | Lead | Deliverables |
|-------|------|--------------|
| 1–2 | Peter Otieno | MySQL schema, data load, SQL analytics ([`Moonstone.sql`](Moonstone.sql)) |
| **3** | **[Nurudeen Showole](https://github.com/showolen-sudo)** | **PySpark cleaning, Spark SQL KPIs, silver/gold outputs** |
| 4 | [Collins Kemboi](https://github.com/kemboic) | Automated medallion pipeline ([`Moonstone_Pipeline_Phase4.ipynb`](Moonstone_Pipeline_Phase4.ipynb)) |

## Architecture

Medallion Architecture (Bronze → Silver → Gold) implemented with PySpark.

- **Bronze**: Raw CSV files in [`bronze/`](bronze/) (aisles, departments, order_items, orders, products)
- **Silver**: Cleansed and enriched Parquet datasets
- **Gold**: Business-ready KPI tables for analytics

## Raw Data

All five Instacart CSV files are included in [`bronze/`](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/tree/main/bronze) — no manual download required after cloning this repo.

| File | Size | Rows (approx.) | Description |
|------|------|----------------|-------------|
| [`departments.csv`](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/departments.csv) | 270 B | 21 | Grocery departments |
| [`aisles.csv`](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/aisles.csv) | 2.6 KB | 134 | Store aisles |
| [`products.csv`](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/products.csv) | 2.1 MB | ~49k | Product catalog |
| [`orders.csv`](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/orders.csv) | 104 MB | ~342k | Customer orders |
| [`order_items.csv`](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/order_items.csv) | 833 MB | ~33M | Order line items |

**Source:** [Instacart Market Basket Analysis dataset](https://www.kaggle.com/c/instacart-market-basket-analysis/data) (public grocery order history).

Large files ([`orders.csv`](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/orders.csv), [`order_items.csv`](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/order_items.csv)) are stored with **Git LFS**. After cloning, run:

```bash
git lfs install
git lfs pull
```

See [`bronze/README.md`](bronze/README.md) for column schemas and direct download links.

## Phase 3 — Processing & Spark ([Nurudeen Showole](https://github.com/showolen-sudo))

### Deliverables
- [`Moonstone_Phase3_Spark_Processing.ipynb`](Moonstone_Phase3_Spark_Processing.ipynb) — unified Phase 3 notebook
- [`phase3/spark_transformations.py`](phase3/spark_transformations.py) — reusable PySpark cleaning and Spark SQL helpers
- [`phase3/run_phase3.py`](phase3/run_phase3.py) — local CLI runner
- [`phase3/sql/kpi_queries.sql`](phase3/sql/kpi_queries.sql) — Spark SQL analytics queries
- [`phase3/notebooks/`](phase3/notebooks/) — per-dataset Colab notebooks (departments, aisles, products, orders, order_items)

### Phase 3 capabilities
- Safe type casting with regex validation
- Structural cleaning with `split()` + `explode()`
- Data enrichment (order periods, department labels, organic flags)
- Dual interface analytics: DataFrame API **and** Spark SQL
- Parquet persistence for silver and gold layers

### How to run Phase 3

**Option A — Jupyter / Colab**
1. Clone this repo (include Git LFS: `git lfs install && git lfs pull`)
2. Open [`Moonstone_Phase3_Spark_Processing.ipynb`](Moonstone_Phase3_Spark_Processing.ipynb)
3. Run all cells

**Option B — Local CLI**
```bash
pip install -r requirements.txt
python phase3/run_phase3.py
```

## Phase 4 — Pipeline & Governance ([Collins Kemboi](https://github.com/kemboic))

1. Clone the repo (raw CSVs are already in [`bronze/`](bronze/))
2. Open [`Moonstone_Pipeline_Phase4.ipynb`](Moonstone_Pipeline_Phase4.ipynb) in Google Colab
3. Point the notebook base path to this repo's `bronze/` folder
4. Run all cells

## Technologies

PySpark • Spark SQL • Medallion Architecture • Parquet • MySQL • Google Colab

**Phase 3 Status:** Complete  
**Phase 4 Status:** Complete & Production-Ready
