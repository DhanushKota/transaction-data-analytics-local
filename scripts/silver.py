from pyspark.sql.functions import col

def run_silver(spark):

    bronze_path = r"C:\Users\Dhanush\PycharmProjects\Transaction_Local\data\bronze\bronze_transactions"
    silver_path = r"C:\Users\Dhanush\PycharmProjects\Transaction_Local\data\silver\sliver_transactions"

    df = spark.read.parquet(bronze_path)
    #print(f"Bronze Count : { df.count() }")
    df_clean = (
        df.filter(
            col("customer_id").isNotNull() &
            col("unit_price").isNotNull() &
            col("amount").isNotNull() &
            (col("unit_price") > 0) &
            (col("amount") > 0) &
            (col("quantity") > 0)
        )
        .dropDuplicates()
    )
    #print(f"Sliver Count : {df_clean.count()}")
    df_clean = (
        df_clean
        .withColumn("customer_id", col("customer_id").cast("int"))
        .withColumn("unit_price", col("unit_price").cast("double"))
        .withColumn("quantity", col("quantity").cast("int"))
        .withColumn("amount", col("amount").cast("double"))
    )
    (
        df_clean.write
            .format("parquet")
            .mode("overwrite")
            .save(silver_path)
    )

    print("Silver layer completed")