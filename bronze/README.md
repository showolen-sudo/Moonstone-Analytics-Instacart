# Bronze — Instacart Raw Data

Full raw CSV files for the Moonstone Analytics Instacart pipeline. Cloned from the [Kaggle Instacart Market Basket Analysis](https://www.kaggle.com/c/instacart-market-basket-analysis/data) dataset and hosted in this repository.

## Files

| File | GitHub | Size | Columns |
|------|--------|------|---------|
| [`departments.csv`](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/departments.csv) | [view / download](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/departments.csv) | 270 B | `department_id`, `department` |
| [`aisles.csv`](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/aisles.csv) | [view / download](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/aisles.csv) | 2.6 KB | `aisle_id`, `aisle` |
| [`products.csv`](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/products.csv) | [view / download](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/products.csv) | 2.1 MB | `product_id`, `product_name`, `aisle_id`, `department_id` |
| [`orders.csv`](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/orders.csv) | [view / download](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/orders.csv) | 104 MB | `order_id`, `user_id`, `eval_set`, `order_number`, `order_dow`, `order_hour_of_day`, `days_since_prior_order` |
| [`order_items.csv`](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/order_items.csv) | [view / download](https://github.com/showolen-sudo/Moonstone-Analytics-Instacart/blob/main/bronze/order_items.csv) | 833 MB | `order_id`, `product_id`, `add_to_cart_order`, `reordered` |

## Git LFS

`orders.csv` and `order_items.csv` exceed GitHub's file size limit and are tracked with **Git LFS**. After cloning:

```bash
git lfs install
git lfs pull
```

Without LFS, you will only get pointer files (~130 bytes) instead of the full CSVs.
