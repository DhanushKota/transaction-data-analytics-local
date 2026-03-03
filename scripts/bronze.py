
def run_bronze(spark):
    raw_path = r"C:\Users\Dhanush\PycharmProjects\Transaction_Local\data\raw"
    bronze_path = r"C:\Users\Dhanush\PycharmProjects\Transaction_Local\data\bronze\bronze_transactions"

    df_bronze = (
        spark.read
            .format("csv")
            .option("header", True)
            .option("inferSchema", True)
            .load(raw_path)
    )

    (
        df_bronze.write
            .format("parquet")
            .mode("overwrite")
            .save(bronze_path)
    )

    #print(f"Bronze Count : {df_bronze.count()}")
    print("Bronze layer completed")
