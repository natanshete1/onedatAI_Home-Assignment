
import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode
from config import BRONZE_DIR, SILVER_DIR

# Configure standard logging for production monitoring
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def process_businesses():
    current_dir = os.path.dirname(os.path.abspath(__file__))
    root_dir = os.path.dirname(current_dir)
    bronze_path = os.path.join(root_dir, BRONZE_DIR)
    json_path = os.path.join(bronze_path, "businesses_raw.json")
    
    silver_path = os.path.join(root_dir, SILVER_DIR, "businesses_clean.parquet")

    # Smart Spark Session initialization (compatible with both Local and Databricks)
    spark_builder = SparkSession.builder.appName("TelAviv_Businesses_Cleaning_Silver")
    if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
        spark_builder = spark_builder.master("local[*]")
    spark = spark_builder.getOrCreate()

    logging.info("Reading Raw Businesses JSON...")
    
    # Real-world APIs often return pretty-printed JSON. 
    # The multiline option is required to parse it correctly into a DataFrame.
    df_raw = spark.read.option("multiline", "true").json(json_path)

    # Flatten the nested GeoJSON array
    df_exploded = df_raw.select(explode(col("features")).alias("feature"))

    df_flattened = df_exploded.select(
        col("feature.attributes.id_esek").cast("integer").alias("id_esek"),
        col("feature.attributes.shimush").cast("string").alias("shimush"),
        col("feature.attributes.shem_rechov").cast("string").alias("shem_rechov"),
        col("feature.attributes.ms_bayit").cast("string").alias("ms_bayit"),
        col("feature.attributes.shetach").cast("integer").alias("shetach"),
        col("feature.attributes.sw_taun_rishui").cast("integer").alias("sw_taun_rishui")
    )

    # Filter invalid records and drop duplicates to ensure idempotency.
    # This prevents calculating double compensation for the same business downstream.
    df_clean = df_flattened.filter(col("id_esek").isNotNull() & col("shem_rechov").isNotNull())
    df_clean = df_clean.dropDuplicates(["id_esek"])

    logging.info("--- Cleaned Businesses Sample ---")
    df_clean.show(5, truncate=False)

    logging.info("Saving Businesses to Silver Layer (Parquet)...")
    
    # Optimize partition size to prevent the "small files problem" in the data lake
    df_clean.coalesce(1).write.mode("overwrite").parquet(silver_path)
    logging.info(f"Success! Businesses saved to: {silver_path}")
    
    # Gracefully release cluster resources (skipped automatically if managed by Databricks)
    if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
        spark.stop()

if __name__ == "__main__":
    process_businesses()