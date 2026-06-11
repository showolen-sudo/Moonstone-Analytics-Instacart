"""Moonstone Instacart Phase 3 — PySpark cleaning and enrichment helpers."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import IntegerType, StructField, StructType


ORDER_ITEMS_SCHEMA = StructType(
    [
        StructField("order_id", IntegerType(), True),
        StructField("product_id", IntegerType(), True),
        StructField("add_to_cart_order", IntegerType(), True),
        StructField("reordered", IntegerType(), True),
    ]
)


def safe_int_cast(column_name: str):
    cleaned = F.regexp_replace(F.col(column_name), r"[^0-9]", "")
    return (
        F.when(cleaned.rlike(r"^[0-9]+$"), cleaned.cast(IntegerType()))
        .otherwise(F.lit(None).cast(IntegerType()))
        .alias(column_name)
    )


def size_band(tags_col: str, output_col: str):
    return (
        F.when(F.size(F.col(tags_col)) <= 1, F.lit("single-word"))
        .when(F.size(F.col(tags_col)) == 2, F.lit("two-word"))
        .otherwise(F.lit("multi-word"))
        .alias(output_col)
    )


def clean_departments(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("department_id", safe_int_cast("department_id"))
        .withColumn("department_clean", F.lower(F.trim(F.col("department"))))
        .withColumn("tags", F.split(F.col("department_clean"), " "))
        .withColumn("tag", F.explode(F.col("tags")))
        .withColumn("dept_size_band", size_band("tags", "dept_size_band"))
        .filter(F.col("department_id").isNotNull())
    )


def clean_aisles(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("aisle_id", safe_int_cast("aisle_id"))
        .withColumn("aisle_clean", F.lower(F.trim(F.col("aisle"))))
        .withColumn("tags", F.split(F.col("aisle_clean"), " "))
        .withColumn("tag", F.explode(F.col("tags")))
        .withColumn("category_size_band", size_band("tags", "category_size_band"))
        .filter(F.col("aisle_id").isNotNull())
    )


def clean_products(df: DataFrame) -> DataFrame:
    clean_name = F.regexp_replace(
        F.regexp_replace(F.trim(F.col("product_name")), r"\s+", " "),
        r"[\x00-\x1F\x7F]",
        "",
    ).alias("product_name")

    dept_label = (
        F.when(F.col("department_id") == 1, "Frozen")
        .when(F.col("department_id") == 2, "Other")
        .when(F.col("department_id") == 3, "Bakery")
        .when(F.col("department_id") == 4, "Produce")
        .when(F.col("department_id") == 5, "Alcohol")
        .when(F.col("department_id") == 6, "International")
        .when(F.col("department_id") == 7, "Beverages")
        .when(F.col("department_id") == 8, "Pet / Animal")
        .when(F.col("department_id") == 9, "Dry Goods & Pasta")
        .when(F.col("department_id") == 10, "Bulk")
        .when(F.col("department_id") == 11, "Personal Care")
        .when(F.col("department_id") == 12, "Meat & Seafood")
        .when(F.col("department_id") == 13, "Pantry")
        .when(F.col("department_id") == 14, "Breakfast")
        .when(F.col("department_id") == 15, "Canned Goods")
        .when(F.col("department_id") == 16, "Dairy & Eggs")
        .when(F.col("department_id") == 17, "Household")
        .when(F.col("department_id") == 18, "Babies")
        .when(F.col("department_id") == 19, "Snacks")
        .when(F.col("department_id") == 20, "Deli")
        .when(F.col("department_id") == 21, "Missing")
        .otherwise("Unknown")
        .alias("department_label")
    )

    name_len = F.length(F.col("product_name"))
    name_len_band = (
        F.when(name_len <= 15, "Short")
        .when(name_len <= 35, "Medium")
        .when(name_len <= 60, "Long")
        .otherwise("Very Long")
        .alias("name_length_band")
    )

    is_organic = (
        F.when(F.lower(F.col("product_name")).contains("organic"), F.lit("Yes"))
        .otherwise(F.lit("No"))
        .alias("is_organic")
    )

    word_count = F.size(F.split(F.trim(F.col("product_name")), r"\s+")).alias("name_word_count")

    typed = df.select(
        safe_int_cast("product_id"),
        clean_name,
        safe_int_cast("aisle_id"),
        safe_int_cast("department_id"),
    )

    enriched = typed.select(
        "*",
        dept_label,
        name_len_band,
        is_organic,
        word_count,
    )

    return enriched.filter(F.col("product_id").isNotNull())


def clean_orders(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("order_id", safe_int_cast("order_id"))
        .withColumn("user_id", safe_int_cast("user_id"))
        .withColumn("order_number", safe_int_cast("order_number"))
        .withColumn("order_dow", safe_int_cast("order_dow"))
        .withColumn("order_hour_of_day", safe_int_cast("order_hour_of_day"))
        .withColumn(
            "days_since_prior_order",
            F.when(F.col("days_since_prior_order").isNull(), F.lit(0.0))
            .otherwise(F.col("days_since_prior_order").cast("double")),
        )
        .withColumn(
            "order_period",
            F.when((F.col("order_hour_of_day") >= 0) & (F.col("order_hour_of_day") <= 6), "Early Morning")
            .when((F.col("order_hour_of_day") > 6) & (F.col("order_hour_of_day") <= 12), "Morning")
            .when((F.col("order_hour_of_day") > 12) & (F.col("order_hour_of_day") <= 18), "Afternoon")
            .otherwise("Evening"),
        )
        .withColumn("order_tags", F.concat_ws(";", F.col("eval_set"), F.col("order_dow")))
        .withColumn("split_tags", F.split(F.col("order_tags"), ";"))
        .withColumn("tag", F.explode(F.col("split_tags")))
        .filter(F.col("order_id").isNotNull())
    )


def clean_order_items(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("order_id", safe_int_cast("order_id"))
        .withColumn("product_id", safe_int_cast("product_id"))
        .withColumn("add_to_cart_order", safe_int_cast("add_to_cart_order"))
        .withColumn("reordered", safe_int_cast("reordered"))
        .filter(F.col("order_id").isNotNull() & F.col("product_id").isNotNull())
    )


def department_kpi_dataframe(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("tag_length", F.length("tag"))
        .groupBy("dept_size_band")
        .agg(
            F.count("tag").alias("tag_count"),
            F.avg("tag_length").alias("avg_tag_length"),
        )
        .orderBy(F.col("tag_count").desc())
    )


def department_kpi_sql(spark: SparkSession) -> DataFrame:
    query = """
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
    ORDER BY c.tag_count DESC
    """
    return spark.sql(query)


def order_period_kpi_sql(spark: SparkSession) -> DataFrame:
    query = """
    SELECT
        order_period,
        tag,
        COUNT(order_id) AS order_count
    FROM orders_clean
    WHERE order_period IN ('Morning', 'Afternoon')
    GROUP BY order_period, tag
    HAVING COUNT(order_id) > 50
    ORDER BY order_period ASC, order_count DESC
    """
    return spark.sql(query)


def products_by_department_sql(spark: SparkSession) -> DataFrame:
    query = """
    SELECT
        department_label,
        COUNT(product_id) AS total_products,
        ROUND(AVG(name_word_count), 2) AS avg_words_in_name,
        SUM(CASE WHEN is_organic = 'Yes' THEN 1 ELSE 0 END) AS organic_count
    FROM products_clean
    WHERE department_label != 'Unknown'
    GROUP BY department_label
    ORDER BY total_products DESC
    """
    return spark.sql(query)


def read_bronze_table(spark: SparkSession, bronze_path: str, table_name: str) -> DataFrame:
    csv_path = f"{bronze_path}/{table_name}.csv"
    if table_name == "order_items":
        return spark.read.csv(csv_path, header=True, schema=ORDER_ITEMS_SCHEMA)
    return spark.read.option("header", True).option("inferSchema", False).csv(csv_path)
