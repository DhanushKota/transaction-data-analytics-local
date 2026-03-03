from pyspark.sql.functions import *

def run_gold(spark):

    silver_path = r"C:\Users\Dhanush\PycharmProjects\Transaction_Local\data\silver\sliver_transactions"
    gold_path = r"C:\Users\Dhanush\PycharmProjects\Transaction_Local\data\gold\gold_transactions"
    gold_csv_path = r"C:\Users\Dhanush\PycharmProjects\Transaction_Local\data\gold\gold_transactions_csv"

    df = spark.read.parquet(silver_path)

    df_gold = df.agg(
        count("*").alias("total_transactions"),
        sum("amount").alias("total_revenue"),
        mean("amount").alias("mean_revenue"),
        median("amount").alias("median_amount"),
        variance("amount").alias("variance_amount"),
        stddev("amount").alias("stddev_amount"),
        max("amount").alias("max_amount"),
        min("amount").alias("min_amount")
    )

    df_bucketed = df.withColumn("amount_bucket", round("amount", -1))

    df_mode = (
        df_bucketed
        .groupBy("amount_bucket")
        .count()
        .orderBy(desc("count"))
        .limit(1)
    )
    mode_value = df_mode.collect()[0]["amount_bucket"]

    df_gold = df_gold.withColumn("mode_amount", lit(mode_value))

    (
        df_gold.write
            .format("parquet")
            .mode("overwrite")
            .save(gold_path)
    )

    (
        df_gold.coalesce(1)  # makes single output file
        .write
        .format("csv")
        .option("header", True)
        .mode("overwrite")
        .save(gold_csv_path)
    )

    print("Gold layer completed")