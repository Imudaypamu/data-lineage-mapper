from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("build_sales_mart").getOrCreate()
CURATED = "s3://acme-curated"

orders = spark.table("raw_db.orders")
customers = spark.table("raw_db.customers")
fx = spark.read.parquet(f"{CURATED}/reference/fx_rates/")

spark.sql("""
    INSERT OVERWRITE TABLE mart.daily_sales
    SELECT o.order_date, c.region, SUM(o.total) AS revenue
    FROM raw_db.orders o
    JOIN raw_db.customers c ON o.customer_id = c.id
    GROUP BY o.order_date, c.region
""")

(orders.join(fx, "currency")
    .groupBy("order_date").agg(F.sum("total").alias("total"))
    .write.mode("overwrite").partitionBy("order_date")
    .parquet(f"{CURATED}/sales_agg/"))