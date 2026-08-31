import os
import sys
import logging

# Configure standard logging for the main orchestrator
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Add the 'src' directory to the system path to allow module imports
current_dir = os.path.dirname(os.path.abspath(__file__))
src_dir = os.path.join(current_dir, "src")
sys.path.append(src_dir)

from data_ingestion import download_data_from_sources
from business_logic import process_businesses
from calculate_compensation import calculate_compensation

def main():
    logging.info("=== Starting Tel Aviv Data Pipeline Execution ===")
    
    try:
        # Step 1: Ingest raw data from external APIs to the Bronze Layer
        logging.info("[Step 1/3] Running Data Ingestion (Bronze Layer)...")
        download_data_from_sources()
        
        # Step 2: Clean and transform raw data into the Silver Layer
        logging.info("[Step 2/3] Processing Businesses (Silver Layer)...")
        process_businesses()
        
        # Step 3: Apply business logic, calculate compensation, and save to the Gold Layer
        logging.info("[Step 3/3] Calculating Compensation & Generating Outputs (Gold Layer)...")
        calculate_compensation()
        
        logging.info("=== Pipeline Executed Successfully! All outputs saved to data/gold ===")
        
    except Exception as e:
        # Log the full stack trace for easier debugging in production environments
        logging.exception("FATAL ERROR: Pipeline execution failed.")
        
        # Send a failure signal to the OS or orchestrator to correctly mark the pipeline run as failed
        sys.exit(1)

if __name__ == "__main__":
    main()