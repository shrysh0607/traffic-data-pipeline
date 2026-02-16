import json
import pandas as pd 
from pathlib import Path


def run_silver_transform(**context):
    execution_date = context["ds_nodash"]
    
    bronze_file = context["ti"].xcom_pull(
        key="bronze_file",
        task_ids="bronze_ingest"
    )
    
    if not bronze_file:
        raise ValueError("Bronze file path was not found in XCOM.")
    
    silver_path=Path("/opt/airflow/data/silver")
    silver_path.mkdir(parents=True, exist_ok=True)
    
    with open(bronze_file) as f:
        data_dict = json.load(f)
        
    df = pd.json_normalize(data_dict)
    records = []
    for _, row in df.iterrows():

        coordinates = row["flowSegmentData.coordinates.coordinate"]

        congestion_pct = round(
            (1 - (row["flowSegmentData.currentSpeed"] /
                row["flowSegmentData.freeFlowSpeed"])) * 100, 2
        )

        delay_time = (
            row["flowSegmentData.currentTravelTime"] -
            row["flowSegmentData.freeFlowTravelTime"]
        )

        records.append({
            "area": row["area"],
            "currentSpeed": row["flowSegmentData.currentSpeed"],
            "freeFlowSpeed": row["flowSegmentData.freeFlowSpeed"],
            "currentTravelTime": row["flowSegmentData.currentTravelTime"],
            "freeFlowTravelTime": row["flowSegmentData.freeFlowTravelTime"],
            "roadClosure": row["flowSegmentData.roadClosure"],
            "start_latitude": coordinates[0]["latitude"],
            "start_longitude": coordinates[0]["longitude"],
            "end_latitude": coordinates[-1]["latitude"],
            "end_longitude": coordinates[-1]["longitude"],
            "congestion_pct": congestion_pct,
            "delay_time": delay_time
        })

    silver_layer = pd.DataFrame(records)

        
    output_file = silver_path / f"traffic_flow_silver_{execution_date}.csv"
    silver_layer.to_csv(output_file, index=False)

    context["ti"].xcom_push(
        key="silver_file",
        value=str(output_file)
    )