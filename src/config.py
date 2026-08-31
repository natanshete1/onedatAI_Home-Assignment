# src/config.py
import os

API_URLS = {
    "businesses_json": "https://gisn.tel-aviv.gov.il/arcgis/rest/services/IView2/MapServer/925/query?where=1%3D1&outFields=*&f=json",
    "street_closures_csv": "https://storage.googleapis.com/test_onedatai/rechov_sagur.csv"
}

# Dynamic paths for Local vs Databricks Cloud environment
if "DATABRICKS_RUNTIME_VERSION" in os.environ:
    # In Databricks, store data safely in DBFS
    BRONZE_DIR = "/dbfs/tmp/onedatAI_data/bronze"
    SILVER_DIR = "/dbfs/tmp/onedatAI_data/silver"
    GOLD_DIR = "/dbfs/tmp/onedatAI_data/gold"
else:
    # Locally use standard project directories
    BRONZE_DIR = "data/bronze"
    SILVER_DIR = "data/silver"
    GOLD_DIR = "data/gold"