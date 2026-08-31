import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, year, expr, sum as _sum, count, least, lit, broadcast
from config import SILVER_DIR, GOLD_DIR 

# Setup basic logging for tracking the pipeline execution
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def calculate_compensation():
    current_dir = os.path.dirname(os.path.abspath(__file__))
    root_dir = os.path.dirname(current_dir)
    
    # Use dynamic paths instead of hardcoded strings for better environment management
    silver_businesses_path = os.path.join(root_dir, SILVER_DIR, "businesses_clean.parquet")
    silver_closures_path = os.path.join(root_dir, SILVER_DIR, "street_closures_clean.parquet")
    gold_output_path = os.path.join(root_dir, GOLD_DIR)

    # 1. Initialize Spark Session (Smart check for Databricks vs Local)
    spark_builder = SparkSession.builder \
        .appName("TelAviv_Compensation_Gold") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
    
    if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
        spark_builder = spark_builder.master("local[*]")
        
    spark = spark_builder.getOrCreate()

    logging.info("Reading Silver Layer Data...")
    df_businesses = spark.read.parquet(silver_businesses_path)
    df_closures = spark.read.parquet(silver_closures_path)

    # 2. Filter closures strictly for the year 2023 (Business Rule 6)
    df_closures_2023 = df_closures.filter(year(col("tr_from")) == 2023)

    # 3. Handle both streets per closure row (Business Rule 5)
    closures_street_1 = df_closures_2023.select(
        col("id").alias("closure_id"),
        col("me_shem_rechov").alias("street_name"),
        col("tr_from"),
        col("tr_to")
    )
    
    closures_street_2 = df_closures_2023.select(
        col("id").alias("closure_id"),
        col("ad_shem_rechov").alias("street_name"),
        col("tr_from"),
        col("tr_to")
    )

    df_affected_streets = closures_street_1.union(closures_street_2) \
        .filter(col("street_name").isNotNull() & (col("street_name") != "")) \
        .distinct()

    # Calculate duration in days for each closure period
    df_closures_duration = df_affected_streets.withColumn(
        "closure_days", 
        expr("datediff(tr_to, tr_from) + 1")
    ).withColumn(
        "closure_days",
        expr("case when closure_days < 1 then 1 else closure_days end")
    )

    # 4. Join businesses with affected streets (Business Rule 1)
    # Using broadcast join to optimize performance since closures DataFrame is small
    df_joined = df_businesses.join(
        broadcast(df_closures_duration),
        df_businesses["shem_rechov"] == df_closures_duration["street_name"],
        "inner"
    )

    # 5. Calculate daily compensation with cap (Business Rules 3 & 4)
    df_comp_calculated = df_joined.withColumn(
        "daily_comp_raw", col("shetach") * lit(100)
    ).withColumn(
        "daily_comp_capped", 
        least(col("daily_comp_raw"), lit(10000))
    ).withColumn(
        "total_event_compensation",
        col("daily_comp_capped") * col("closure_days")
    )

    # 6. Aggregate Final Business Outputs
    df_annual_per_business = df_comp_calculated.groupBy(
        "id_esek", "shem_rechov", "shimush"
    ).agg(
        _sum("total_event_compensation").alias("annual_compensation"),
        _sum("shetach").alias("total_affected_shetach")
    ).withColumn(
        "cost_per_area",
        col("annual_compensation") / col("total_affected_shetach")
    )

    df_annual_per_street = df_annual_per_business.groupBy("shem_rechov").agg(
        _sum("annual_compensation").alias("street_total_compensation"),
        count("id_esek").alias("affected_businesses_count"),
        _sum("total_affected_shetach").alias("street_total_shetach")
    ).withColumn(
        "street_cost_per_area",
        col("street_total_compensation") / col("street_total_shetach")
    )

    logging.info("--- Saving Gold Outputs ---")
    os.makedirs(gold_output_path, exist_ok=True)
    
    business_output_path = os.path.join(gold_output_path, "annual_compensation_per_business.parquet")
    street_output_path = os.path.join(gold_output_path, "annual_compensation_per_street.parquet")

    # Using coalesce(1) because the final aggregated data is small enough for a single file
    df_annual_per_business.coalesce(1).write.mode("overwrite").parquet(business_output_path)
    df_annual_per_street.coalesce(1).write.mode("overwrite").parquet(street_output_path)

    logging.info(f"Business output successfully saved to: {business_output_path}")
    logging.info(f"Street output successfully saved to: {street_output_path}")

    # Release Spark resources (skipped automatically if managed by Databricks)
    if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
        spark.stop()

if __name__ == "__main__":
    calculate_compensation()