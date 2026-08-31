import os
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import col, to_timestamp

def clean_data():
    # Setup paths relative to the project root
    current_dir = os.path.dirname(os.path.abspath(__file__))
    root_dir = os.path.dirname(current_dir)
    
    bronze_csv_path = os.path.join(root_dir, "data", "bronze", "street_closures_raw.csv")
    silver_parquet_path = os.path.join(root_dir, "data", "silver", "street_closures_clean.parquet")
    
    # Init Spark session - forcing legacy time parser to handle the specific d/M/yyyy format
    spark = SparkSession.builder \
        .appName("TelAviv_Data_Cleaning_Silver") \
        .master("local[*]") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()

    closures_schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("id_rechov", IntegerType(), True),
        StructField("me_k_rechov", IntegerType(), True),
        StructField("me_shem_rechov", StringType(), True),
        StructField("ad_k_rechov", IntegerType(), True),
        StructField("ad_shem_rechov", StringType(), True),
        StructField("tr_from", StringType(), True),
        StructField("tr_to", StringType(), True), 
        StructField("k_sug", IntegerType(), True),
        StructField("t_sug", StringType(), True),
        StructField("k_sgira", IntegerType(), True),
        StructField("shaot", StringType(), True),
        StructField("sw_laila", IntegerType(), True) 
    ])
    
    df_closures = spark.read.csv(
        bronze_csv_path,
        header=True,
        schema=closures_schema
    )

    # Drop invalid records and apply type casting
    df_clean = (
        df_closures
        .filter(col("id_rechov").isNotNull())
        .withColumn("tr_from", to_timestamp(col("tr_from"), "d/M/yyyy"))
        .withColumn("tr_to", to_timestamp(col("tr_to"), "d/M/yyyy"))
        .withColumn("sw_laila", col("sw_laila").cast("boolean"))
    )

    # Quick sanity check for local dev
    print("--- Cleaned Data Sample ---")
    df_clean.show(5)

    print(f"Saving cleaned data to {silver_parquet_path}...")
    
    # Coalesce to 1 to prevent small files issue in the silver layer
    df_clean.coalesce(1).write.mode("overwrite").parquet(silver_parquet_path)
    
    print("Success! Silver layer updated.")

if __name__ == "__main__":
    clean_data()