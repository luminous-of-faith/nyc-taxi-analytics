from pyspark.sql import SparkSession
import os
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, LongType,
    TimestampType, DoubleType,StringType
)
from pyspark.sql.functions import (
    col,
    when,
    lit,
    unix_timestamp
)


RAW_YELLOW_SCHEMA = StructType([
    StructField("VendorID", LongType(), True),
    StructField("tpep_pickup_datetime", TimestampType(), True),
    StructField("tpep_dropoff_datetime", TimestampType(), True),
    StructField("passenger_count", DoubleType(), True),
    StructField("trip_distance", DoubleType(), True),
    StructField("RatecodeID", DoubleType(), True),
    StructField("store_and_fwd_flag", StringType(), True),
    StructField("PULocationID", IntegerType(), True),
    StructField("DOLocationID", IntegerType(), True),
    StructField("payment_type", IntegerType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("extra", DoubleType(), True),
    StructField("mta_tax", DoubleType(), True),
    StructField("tip_amount", DoubleType(), True),
    StructField("tolls_amount", DoubleType(), True),
    StructField("improvement_surcharge", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("congestion_surcharge", DoubleType(), True),
    StructField("airport_fee", DoubleType(), True),
])

RAW_DATA_PATH = "D:/DA project/NYC Taxi Project/data/raw/yellow/"
STAGED_DATA_PATH = "D:/DA project/NYC Taxi Project/data/staged/yellow/"

def create_spark():
    return (
        SparkSession.builder
        .appName("NYC Taxi Cleaning")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        # 🔑 CRITICAL FIX
        .config("spark.sql.parquet.enableVectorizedReader", "false")

        .getOrCreate()
    )






def read_raw_data(spark):
    base_path = RAW_DATA_PATH
    files = [
        os.path.join(base_path, f)
        for f in os.listdir(base_path)
        if f.endswith(".parquet")
    ]

    dfs = []

    for file in files:
        df = spark.read.parquet(file)

        # 🔑 Normalize schema explicitly
        df = (
            df
            .withColumn("VendorID", col("VendorID").cast("long"))
            .withColumn("passenger_count", col("passenger_count").cast("double"))
            .withColumn("RatecodeID", col("RatecodeID").cast("double"))
            .withColumn("PULocationID", col("PULocationID").cast("int"))
            .withColumn("DOLocationID", col("DOLocationID").cast("int"))
            .withColumn("payment_type", col("payment_type").cast("int"))
            .withColumn("airport_fee", col("airport_fee").cast("double"))
        )

        dfs.append(df)

    # Union all normalized DataFrames
    unified_df = dfs[0]
    for df in dfs[1:]:
        unified_df = unified_df.unionByName(df, allowMissingColumns=True)

    return unified_df



def apply_cleaning_rules(df):
    df = (
        df
        # -----------------------------
        # VALID TIMESTAMP CHECK (HARD RULE)
        # -----------------------------
        .withColumn(
            "is_valid_trip",
            when(
                (col("tpep_pickup_datetime").isNotNull()) &
                (col("tpep_dropoff_datetime").isNotNull()) &
                (col("tpep_dropoff_datetime") > col("tpep_pickup_datetime")),
                lit(True)
            ).otherwise(lit(False))
        )

        # -----------------------------
        # TRIP DURATION (ONLY IF VALID)
        # -----------------------------
        .withColumn(
            "trip_duration_minutes",
            when(
                col("is_valid_trip"),
                (unix_timestamp("tpep_dropoff_datetime") -
                 unix_timestamp("tpep_pickup_datetime")) / 60
            ).otherwise(lit(None))
        )

        # -----------------------------
        # DISTANCE VALIDITY (SOFT RULE)
        # -----------------------------
        .withColumn(
            "has_valid_distance",
            when(col("trip_distance") > 0, lit(True)).otherwise(lit(False))
        )

        # -----------------------------
        # VENDOR STATUS (DESCRIPTIVE)
        # -----------------------------
        .withColumn(
            "vendor_status",
            when(col("VendorID").isNull(), lit("UNKNOWN"))
            .otherwise(lit("KNOWN"))
        )
    )

    return df

def write_staged_data(df):
    (
        df
        .filter(col("is_valid_trip") == True)
        .write
        .mode("overwrite")
        .parquet(STAGED_DATA_PATH)
    )

def main():
    spark = create_spark()

    raw_df = read_raw_data(spark)
    cleaned_df = apply_cleaning_rules(raw_df)

    print("Total raw rows:", raw_df.count())
    print("Valid trips:", cleaned_df.filter(col("is_valid_trip")).count())

    write_staged_data(cleaned_df)

    spark.stop()

if __name__ == "__main__":
    main()
