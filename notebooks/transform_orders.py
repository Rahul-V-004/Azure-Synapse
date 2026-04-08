"""
Synapse Spark Notebook — Transform E-Commerce Orders
=====================================================
This notebook runs in a Synapse Spark Pool. Paste each cell into
Synapse Studio's notebook editor (Language: PySpark).

Pipeline:
  1. Read raw CSV from ADLS Gen2
  2. Cast types and validate schema
  3. Add enrichment columns (price_tier, rating_tier, profit_estimate, etc.)
  4. Produce 4 output datasets as Parquet:
     - enriched_orders (full enriched fact table)
     - daily_summary (aggregated by date, category, region)
     - category_summary (aggregated by category)
     - product_summary (aggregated by product)
  5. Write Parquet to ADLS Gen2 processed-data/ folder
"""

# ============================================================
# Cell 1: Configuration
# ============================================================
# Replace <your-storage-account> with your ADLS Gen2 storage account name
# Replace <your-container> with your filesystem/container name

STORAGE_ACCOUNT = "<your-storage-account>"
CONTAINER = "<your-container>"

RAW_PATH = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/raw-data/orders/"
OUTPUT_BASE = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/processed-data"

print(f"Raw data path:    {RAW_PATH}")
print(f"Output base path: {OUTPUT_BASE}")

# ============================================================
# Cell 2: Read Raw CSV
# ============================================================
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, DateType, TimestampType
)

# Define expected schema
schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("customer_name", StringType(), True),
    StructField("customer_city", StringType(), True),
    StructField("order_date", StringType(), False),
    StructField("order_timestamp", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("category", StringType(), True),
    StructField("unit_price", StringType(), True),
    StructField("quantity", StringType(), True),
    StructField("subtotal", StringType(), True),
    StructField("discount_pct", StringType(), True),
    StructField("discount_amount", StringType(), True),
    StructField("total_amount", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("region", StringType(), True),
    StructField("order_status", StringType(), True),
    StructField("product_rating", StringType(), True),
])

raw_df = spark.read.csv(RAW_PATH, header=True, schema=schema)

print(f"Loaded {raw_df.count()} raw orders")
raw_df.printSchema()
raw_df.show(5, truncate=False)

# ============================================================
# Cell 3: Cast Types
# ============================================================
typed_df = raw_df.select(
    F.col("order_id"),
    F.col("customer_id"),
    F.col("customer_name"),
    F.col("customer_city"),
    F.to_date("order_date", "yyyy-MM-dd").alias("order_date"),
    F.to_timestamp("order_timestamp").alias("order_timestamp"),
    F.col("product_id").cast(IntegerType()),
    F.col("product_name"),
    F.col("brand"),
    F.col("category"),
    F.col("unit_price").cast(DoubleType()),
    F.col("quantity").cast(IntegerType()),
    F.col("subtotal").cast(DoubleType()),
    F.col("discount_pct").cast(IntegerType()),
    F.col("discount_amount").cast(DoubleType()),
    F.col("total_amount").cast(DoubleType()),
    F.col("payment_method"),
    F.col("region"),
    F.col("order_status"),
    F.col("product_rating").cast(DoubleType()),
)

print(f"Typed DataFrame: {typed_df.count()} rows")
typed_df.printSchema()

# ============================================================
# Cell 4: Enrich — Add Derived Columns
# ============================================================
enriched_df = typed_df.withColumns({
    "order_year": F.year("order_date"),
    "order_month": F.month("order_date"),
    "order_day": F.dayofmonth("order_date"),
    "day_name": F.date_format("order_date", "EEEE"),
    "price_tier": F.when(F.col("unit_price") < 20, "Budget")
                   .when(F.col("unit_price") < 100, "Mid-Range")
                   .when(F.col("unit_price") < 500, "Premium")
                   .otherwise("Luxury"),
    "order_size": F.when(F.col("quantity") == 1, "Single")
                   .when(F.col("quantity") <= 3, "Small")
                   .otherwise("Bulk"),
    "has_discount": (F.col("discount_pct") > 0).cast("boolean"),
    "profit_estimate": F.round(F.col("total_amount") * 0.30, 2),
    "rating_tier": F.when(F.col("product_rating") >= 4.5, "Excellent")
                    .when(F.col("product_rating") >= 4.0, "Good")
                    .when(F.col("product_rating") >= 3.0, "Average")
                    .otherwise("Below Average"),
})

print(f"Enriched DataFrame: {enriched_df.count()} rows, {len(enriched_df.columns)} columns")
enriched_df.show(5)

# ============================================================
# Cell 5: Aggregate — Daily Summary
# ============================================================
daily_summary_df = enriched_df.groupBy("order_date", "category", "region").agg(
    F.count("*").alias("total_orders"),
    F.round(F.sum("total_amount"), 2).alias("total_revenue"),
    F.round(F.avg("total_amount"), 2).alias("avg_order_value"),
    F.sum("quantity").alias("total_units_sold"),
    F.round(F.sum("discount_amount"), 2).alias("total_discounts"),
    F.round(F.sum("profit_estimate"), 2).alias("estimated_profit"),
    F.countDistinct("customer_id").alias("unique_customers"),
)

print(f"Daily Summary: {daily_summary_df.count()} rows")
daily_summary_df.show(5)

# ============================================================
# Cell 6: Aggregate — Category Summary
# ============================================================
category_summary_df = enriched_df.groupBy("category").agg(
    F.count("*").alias("total_orders"),
    F.round(F.sum("total_amount"), 2).alias("total_revenue"),
    F.round(F.avg("total_amount"), 2).alias("avg_order_value"),
    F.round(F.avg(F.col("discount_pct").cast("double")), 2).alias("avg_discount_pct"),
    F.sum("quantity").alias("total_units_sold"),
    F.countDistinct("customer_id").alias("unique_customers"),
    F.countDistinct("product_id").alias("unique_products"),
)

print(f"Category Summary: {category_summary_df.count()} rows")
category_summary_df.show(5)

# ============================================================
# Cell 7: Aggregate — Product Summary
# ============================================================
product_summary_df = enriched_df.groupBy(
    "product_id", "product_name", "category", "brand", "product_rating", "rating_tier"
).agg(
    F.count("*").alias("times_ordered"),
    F.round(F.sum("total_amount"), 2).alias("total_revenue"),
    F.round(F.avg("unit_price"), 2).alias("avg_selling_price"),
    F.sum("quantity").alias("total_units_sold"),
)

print(f"Product Summary: {product_summary_df.count()} rows")
product_summary_df.show(5)

# ============================================================
# Cell 8: Write Parquet to ADLS Gen2
# ============================================================
# Enriched orders — partitioned by category and order_status
enriched_df.write.mode("overwrite") \
    .partitionBy("category", "order_status") \
    .parquet(f"{OUTPUT_BASE}/enriched-orders/")
print("Wrote enriched-orders/")

# Daily summary — partitioned by category
daily_summary_df.write.mode("overwrite") \
    .partitionBy("category") \
    .parquet(f"{OUTPUT_BASE}/daily-summary/")
print("Wrote daily-summary/")

# Category summary
category_summary_df.write.mode("overwrite") \
    .parquet(f"{OUTPUT_BASE}/category-summary/")
print("Wrote category-summary/")

# Product summary
product_summary_df.write.mode("overwrite") \
    .parquet(f"{OUTPUT_BASE}/product-summary/")
print("Wrote product-summary/")

print("\nAll outputs written to processed-data/")
print("Next step: Query with Serverless SQL (see sql/create_views.sql)")
