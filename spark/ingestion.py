from pyspark.sql import SparkSession
from pyspark.sql.functions import col

RAW_DATA_PATH = "D:/DA project/NYC Taxi Project/data/raw/yellow/"

def create_spark():
    return (
        SparkSession.builder
        .appName("NYC Taxi Ingestion")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

def read_raw_yellow_trips(spark):
    df = spark.read.parquet(RAW_DATA_PATH)
    return df

def main():
    spark = create_spark()

    df = read_raw_yellow_trips(spark)

    print("Schema:")
    df.printSchema()


    print("Row count:")
    print(df.count())

    print("Sample records:")
    df.select("VendorID").show(5)
    df.show(5, truncate=False)

    spark.stop()

if __name__ == "__main__":
    main()
