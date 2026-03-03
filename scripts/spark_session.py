from pyspark.sql import SparkSession

def create_spark():
    return (
        SparkSession.builder
            .appName("TransactionPipeline")
            .master("local[*]")
            .getOrCreate()
    )