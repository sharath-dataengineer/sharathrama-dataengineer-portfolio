# Spark broadcast join — production example

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("broadcast-join-example").getOrCreate()

# Large fact: orders (billions of rows)
orders = spark.table("gold.orders")

# Small dimension: countries (< 500 rows, ~2 MB)
countries = spark.table("dim.countries")

# Before: sort-merge shuffle join
# slow = orders.join(countries, "country_code")

# After: broadcast hint eliminates shuffle on dimension side
optimized = orders.join(F.broadcast(countries), "country_code")

# Verify in Spark UI: no Exchange node on dimension side
optimized.explain(mode="formatted")

# Production guardrail: only broadcast if dimension < threshold
dim_size = countries.rdd.map(lambda r: len(str(r))).sum()
BROADCAST_THRESHOLD_BYTES = 50 * 1024 * 1024  # 50 MB

if dim_size < BROADCAST_THRESHOLD_BYTES:
    result = orders.join(F.broadcast(countries), "country_code")
else:
    result = orders.join(countries, "country_code")  # fall back to AQE

result.write.mode("overwrite").saveAsTable("gold.orders_enriched")
