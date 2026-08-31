# src/data_ingestion.py
import requests
import os
import logging
from config import API_URLS, BRONZE_DIR

# Configure standard logging for production monitoring
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def download_data_from_sources():
    """
    Downloads raw data from the city's API and GCS bucket,
    and saves them locally to the bronze data layer.
    """
    
    # CODE REVIEW FIX: Absolute Paths
    # Dynamically resolve the absolute path to the project root to prevent CWD bugs.
    current_dir = os.path.dirname(os.path.abspath(__file__))
    root_dir = os.path.dirname(current_dir)
    bronze_path = os.path.join(root_dir, BRONZE_DIR)
    
    os.makedirs(bronze_path, exist_ok=True)

    # --- Fetching Business Data (JSON) ---
    logging.info("Downloading Business JSON from API...")
    try:
        # Added a 15-second timeout to prevent the pipeline from hanging indefinitely
        business_response = requests.get(API_URLS["businesses_json"], timeout=15)
        
        # Validate that the HTTP request was successful (Status 200 OK)
        business_response.raise_for_status()
        
        json_path = os.path.join(bronze_path, "businesses_raw.json")
        with open(json_path, "w", encoding='utf-8') as f:
            f.write(business_response.text)
            
        logging.info("Business JSON saved successfully!")
            
    except requests.exceptions.RequestException as e:
        logging.error(f"Network error occurred while fetching Business JSON: {e}")
        # Re-raise the exception to formally fail the task in the orchestrator (e.g., Airflow)
        raise 

    # --- Fetching Street Closures Data (CSV) ---
    logging.info("Downloading Street Closures CSV...")
    try:
        closures_response = requests.get(API_URLS["street_closures_csv"], timeout=15)
        
        closures_response.raise_for_status()
        
        csv_path = os.path.join(bronze_path, "street_closures_raw.csv")
        with open(csv_path, "wb") as f:
            f.write(closures_response.content)
            
        logging.info("Street Closures CSV saved successfully!")
            
    except requests.exceptions.RequestException as e:
         logging.error(f"Network error occurred while fetching Closures CSV: {e}")
         raise 

if __name__ == "__main__":
    download_data_from_sources()