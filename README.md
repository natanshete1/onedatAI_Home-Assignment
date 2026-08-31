# Tel Aviv Business Compensation & Street Closures Pipeline

A distributed data pipeline system that processes raw data from the Tel Aviv-Yafo municipality, cleans it through local data lake layers, and calculates business compensation eligibilities for the year 2023 based on rigorous business rules.

## System Architecture (Medallion Architecture)
* **Bronze Layer (Raw):** Ingests raw data (business JSON and street closures CSV) directly from external APIs and saves them in their original format.
* **Silver Layer (Cleaned & Parquet):** Loads data using strict schemas (`StructType`), cleans null values, accurately parses timestamps, and optimizes storage into a compressed columnar format (`Parquet`) while preventing the small files problem using `coalesce`.
* **Gold Layer (Business Outputs):** Executes an optimized distributed `Broadcast Join`, strictly filters for the year 2023, enforces daily compensation caps (10,000 ILS per business), and generates key annual reports including the "cost per area" metric (`cost_per_area`).

## Project Structure
```text
onedatAI_Home-Assignment/
├── data/
│   ├── bronze/       # Raw data files
│   ├── silver/       # Cleaned Parquet files
│   └── gold/         # Final business reports and outputs
├── src/
│   ├── config.py
│   ├── data_ingestion.py
|   ├── data_cleaning
│   ├── business_logic.py
│   └── calculate_compensation.py
├── main.py           # Main pipeline orchestrator
└── README.md
```

## System Requirements
Python 3.8+

Apache Spark / PySpark

Required Python libraries: requests, pyspark

## Quick Start
Ensure all required libraries are installed, then execute the main orchestrator script to run the pipeline end-to-end:

## Bash
python3 main.py
