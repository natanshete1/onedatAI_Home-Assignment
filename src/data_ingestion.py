import requests
import os


def download_data_from_sources():
    """
    Downloads raw data from the city's API and GCS bucket,
    and saves them locally to the bronze data layer.
    """
    # 1. Set up the relative paths
    # We want to save our raw files in data/bronze/
    bronze_dir = "data/bronze"

    # 2. Ensure the directory exists (Good engineering practice)
    os.makedirs(bronze_dir, exist_ok=True)

    # 3. Source 1: The Business API (JSON)
    print("Downloading Business JSON from API...")
    business_url = "https://gisn.tel-aviv.gov.il/arcgis/rest/services/IView2/MapServer/925/query?where=1%3D1&outFields=*&f=json"
    business_response = requests.get(business_url)

    # Check if the request was successful
    if business_response.status_code == 200:
        # We save it as JSON. The text property holds the raw string.
        with open(f"{bronze_dir}/businesses_raw.json", "w", encoding='utf-8') as f:
            f.write(business_response.text)
        print("Business JSON saved successfully!")
    else:
        print(f"Failed to download Business JSON. Status Code: {business_response.status_code}")

    # 4. Source 2: The Street Closures (CSV)
    print("Downloading Street Closures CSV...")
    closures_url = "https://storage.googleapis.com/test_onedatai/rechov_sagur.csv"
    closures_response = requests.get(closures_url)

    if closures_response.status_code == 200:
        # We save it as CSV. We use 'wb' (write binary) for files from GCS
        with open(f"{bronze_dir}/street_closures_raw.csv", "wb") as f:
            f.write(closures_response.content)
        print("Street Closures CSV saved successfully!")
    else:
        print(f"Failed to download Street Closures CSV. Status Code: {closures_response.status_code}")


if __name__ == "__main__":
    download_data_from_sources()