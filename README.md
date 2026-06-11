# Moonstone Analytics – Instacart Data Engineering Project

End-to-end data pipeline for Instacart market basket analysis using MySQL, PySpark, and a medallion architecture.

**Team**
- Peter Otieno – Database & Schema Lead
- **Nurudeen Showole – Processing & Spark Lead**
- Collins Kemboi – Pipeline & Governance Lead

## Project Phases

| Phase | Lead | Deliverables |
|-------|------|--------------|
| 1–2 | Peter Otieno | MySQL schema, data load, SQL analytics (`Moonstone.sql`) |
| **3** | **Nurudeen Showole** | **PySpark cleaning, Spark SQL KPIs, silver/gold outputs** |
| 4 | Collins Kemboi | Automated medallion pipeline (`Moonstone_Pipeline_Phase4.ipynb`) |

## Architecture

Medallion Architecture (Bronze → Silver → Gold) implemented with PySpark.

- **Bronze**: Raw CSV files in `bronze/` (aisles, departments, order_items, orders, products)
- **Silver**: Cleansed and enriched Parquet datasets
- **Gold**: Business-ready KPI tables for analytics

## Raw Data

The five Instacart CSV files live in `bronze/`:

| File | Description |
|------|-------------|
| `departments.csv` | 21 grocery departments |
| `aisles.csv` | 134 store aisles |
| `products.csv` | ~49k products |
| `orders.csv` | ~342k orders |
| `order_items.csv` | ~33M order line items |

Source: [Instacart Market Basket Analysis dataset](https://www.kaggle.com/c/instacart-market-basket-analysis/data) (public grocery order history).

Large files (`orders.csv`, `order_items.csv`) are tracked with **Git LFS**.

## Phase 3 — Processing & Spark (Nurudeen Showole)

### Deliverables
- `Moonstone_Phase3_Spark_Processing.ipynb` — unified Phase 3 notebook
- `phase3/spark_transformations.py` — reusable PySpark cleaning and Spark SQL helpers
- `phase3/run_phase3.py` — local CLI runner
- `phase3/sql/kpi_queries.sql` — Spark SQL analytics queries
- `phase3/notebooks/` — per-dataset Colab notebooks (departments, aisles, products, orders, order_items)

### Phase 3 capabilities
- Safe type casting with regex validation
- Structural cleaning with `split()` + `explode()`
- Data enrichment (order periods, department labels, organic flags)
- Dual interface analytics: DataFrame API **and** Spark SQL
- Parquet persistence for silver and gold layers

### How to run Phase 3

**Option A — Jupyter / Colab**
1. Clone this repo (include Git LFS: `git lfs install && git lfs pull`)
2. Open `Moonstone_Phase3_Spark_Processing.ipynb`
3. Run all cells

**Option B — Local CLI**
```bash
pip install -r requirements.txt
python phase3/run_phase3.py
```

## Phase 4 — Pipeline & Governance (Collins Kemboi)

1. Clone the repo (raw CSVs are already in `bronze/`)
2. Open `Moonstone_Pipeline_Phase4.ipynb` in Google Colab
3. Point the notebook base path to this repo's `bronze/` folder
4. Run all cells

## Technologies

PySpark • Spark SQL • Medallion Architecture • Parquet • MySQL • Google Colab

**Phase 3 Status:** Complete  
**Phase 4 Status:** Complete & Production-Ready
