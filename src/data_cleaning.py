import os
from pyspark.sql import SparkSession


def clean_data():
    # נתיבים דינמיים
    current_dir = os.path.dirname(os.path.abspath(__file__))
    root_dir = os.path.dirname(current_dir)
    bronze_dir = os.path.join(root_dir, "data", "bronze")
    csv_path = os.path.join(bronze_dir, "street_closures_raw.csv")

    # התנעת מנהל העבודה של ספארק
    spark = SparkSession.builder \
        .appName("TelAviv_Data_Cleaning_Silver") \
        .master("local[*]") \
        .getOrCreate()

    # קריאת קובץ ה-CSV עם הפרמטרים הנכונים
    df_closures = spark.read.csv(
        csv_path,
        header=True,
        inferSchema=True
    )

    print("--- Street Closures Schema ---")
    df_closures.printSchema()

    print("--- First 5 Rows ---")
    df_closures.show(5)


if __name__ == "__main__":
    clean_data()