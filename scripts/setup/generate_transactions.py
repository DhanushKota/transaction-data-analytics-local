from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = (
    SparkSession.builder
    .appName("GenerateRawTransactions")
    .master("local[*]")
    .getOrCreate()
)

# Create base data
df = spark.range(1_000_000).withColumnRenamed("id", "transaction_id")

df = (
    df.withColumn("customer_id", (rand() * 10000).cast("int"))
    .withColumn("unit_price", (rand() * 990 + 10).cast("double"))
    .withColumn("quantity", (rand() * 9 + 1).cast("int"))
    .withColumn("transaction_date", current_timestamp())
)

df = df.withColumn("amount", col("unit_price") * col("quantity"))

df = df.withColumn(
    "unit_price",
    when(rand() < 0.1, None).otherwise(col("unit_price"))
)

df = df.withColumn(
    "customer_id",
    when(rand() < 0.05, None).otherwise(col("customer_id"))
)

df = df.withColumn(
    "amount",
    when(col("unit_price").isNull(), None)
    .otherwise(col("unit_price") * col("quantity"))
)

duplicates = df.sample(0.05)
df_dirty = df.union(duplicates)

df_dirty.write \
    .mode("overwrite") \
    .option("header", True) \
    .csv(r"C:\Users\Dhanush\PycharmProjects\Transaction_Local\data\raw")

print("Bronze raw data generated successfully!")

spark.stop()
