-- Moonstone Instacart Phase 3 — Spark SQL analytics (run after temp views are registered)

-- Department tag KPI (matches DataFrame API output)
WITH base AS (
    SELECT
        department_id,
        department_clean,
        tag,
        dept_size_band,
        LENGTH(tag) AS tag_length
    FROM departments_clean
    WHERE department_id IS NOT NULL
),
tag_counts AS (
    SELECT dept_size_band, COUNT(tag) AS tag_count
    FROM base
    GROUP BY dept_size_band
),
tag_lengths AS (
    SELECT dept_size_band, AVG(tag_length) AS avg_tag_length
    FROM base
    GROUP BY dept_size_band
)
SELECT
    c.dept_size_band,
    c.tag_count,
    l.avg_tag_length
FROM tag_counts c
JOIN tag_lengths l ON c.dept_size_band = l.dept_size_band
ORDER BY c.tag_count DESC;

-- Peak order periods (Morning / Afternoon)
SELECT
    order_period,
    tag,
    COUNT(order_id) AS order_count
FROM orders_clean
WHERE order_period IN ('Morning', 'Afternoon')
GROUP BY order_period, tag
HAVING COUNT(order_id) > 50
ORDER BY order_period ASC, order_count DESC;

-- Products per department
SELECT
    department_label,
    COUNT(product_id) AS total_products,
    ROUND(AVG(name_word_count), 2) AS avg_words_in_name,
    SUM(CASE WHEN is_organic = 'Yes' THEN 1 ELSE 0 END) AS organic_count
FROM products_clean
WHERE department_label != 'Unknown'
GROUP BY department_label
ORDER BY total_products DESC;

-- Reorder rate by department (order_items joined to products)
SELECT
    p.department_label,
    ROUND(AVG(oi.reordered), 4) AS reorder_rate,
    COUNT(*) AS line_items
FROM order_items_clean oi
JOIN products_clean p ON oi.product_id = p.product_id
GROUP BY p.department_label
ORDER BY reorder_rate DESC;
