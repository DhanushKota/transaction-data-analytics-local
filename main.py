from scripts.spark_session import create_spark
from scripts.bronze import run_bronze
from scripts.silver import run_silver
from scripts.gold import run_gold


def main():

    spark = create_spark()

    print("Starting Bronze Layer...")
    run_bronze(spark)

    print("Starting Silver Layer...")
    run_silver(spark)

    print("Starting Gold Layer...")
    run_gold(spark)

    spark.stop()

    print("Pipeline Completed Successfully!")


if __name__ == "__main__":
    main()