import os
from dotenv import load_dotenv
import json
import requests
from datetime import datetime
from pathlib import Path

load_dotenv()

API_KEY = os.getenv("TRAFFIC_KEY_API")

print("Your API Key is: ", API_KEY)

locations = {
    "Hinjawadi Phase 1": "18.5912,73.7372",
    "Hinjawadi Phase 2": "18.5975,73.7217",
    "Hinjawadi Phase 3": "18.6008,73.7096",
    "Shivaji Chowk": "18.5940,73.7446",
    "Bhumkar Chowk": "18.6016,73.7530",
    "Wakad": "18.5970,73.7630",
    "Shivaji Nagar": "18.5308,73.8470",
    "Yerwada": "18.5530,73.8783",
    "Viman Nagar": "18.5679,73.9143",
    "Nigdi": "18.6513,73.7666",
    "Baner": "18.5590,73.7868",
    "Aundh": "18.5603,73.8077",
    "Kothrud": "18.5074,73.8077",
    "Kharadi": "18.5516,73.9390"
}

url = "https://api.tomtom.com/traffic/services/4/flowSegmentData/relative0/10/json"

params = {
    "point": "19.0760,72.8777",   # Mumbai
    "unit": "KMPH",
    "openLr": "false",
    "key": "M6PYPqIZ3qPZFeHuHE4ugsrN5j9p2ltN"
}

def run_bronze_ingestion(**context):
    
    #if not API_KEY:
        #raise ValueError("API Key not found in environment variables")

    all_data = []

    for area, point in locations.items():

        params = {
            "point": point,
            "unit": "KMPH",
            "openLr": "false",
            "key": "M6PYPqIZ3qPZFeHuHE4ugsrN5j9p2ltN"
        }

        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()

        data = response.json()

        # Add metadata
        data["area"] = area
        data["ingestion_time"] = datetime.utcnow().isoformat()

        all_data.append(data)

    timestamp = datetime.utcnow().strftime("%Y%m%d%H%M%S")
    
    timestamp1 = datetime.timestamp
    print("TimeStamp: ",timestamp)
    
    path = Path(f"/opt/airflow/data/bronze/traffic_flow_{timestamp}.json")
    print("File path: ", path)
    
    with open(path, "w") as f:
        json.dump(all_data, f)
        
    context["ti"].xcom_push(key="bronze_file", value=str(path))