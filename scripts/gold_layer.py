import pandas as pd
from pathlib import Path
from datetime import datetime


def run_gold_aggregation(**context):

    execution_date = context["ds_nodash"]
    execution_ts = datetime.utcnow().isoformat()

    silver_file = context["ti"].xcom_pull(
        key="silver_file",
        task_ids="silver_transform"
    )

    if not silver_file:
        raise ValueError("Silver file path not found in XCOM")

    df = pd.read_csv(silver_file)

    gold_path = Path("/opt/airflow/data/gold")
    gold_path.mkdir(parents=True, exist_ok=True)


    def categorize_congestion(x):
        if x < 5:
            return "Low"
        elif x < 15:
            return "Medium"
        else:
            return "High"

    df["congestion_category"] = df["congestion_pct"].apply(categorize_congestion)

    df["delay_category"] = df["delay_time"].apply(
        lambda x: "No Delay" if x == 0 else "Delayed"
    )

    df["congestion_rank"] = df["congestion_pct"].rank(
        ascending=False,
        method="dense"
    )

    df["execution_date"] = execution_date
    df["execution_timestamp"] = execution_ts

    gold_df = df[[
        "execution_date",
        "execution_timestamp",
        "area",
        "currentSpeed",
        "freeFlowSpeed",
        "congestion_pct",
        "congestion_category",
        "delay_time",
        "delay_category",
        "congestion_rank",
        "roadClosure"
    ]]

    output_file = gold_path / "traffic_gold_area_history.csv"

    gold_df.to_csv(
        output_file,
        mode="a",
        header=not output_file.exists(),
        index=False
    )

    context["ti"].xcom_push(
        key="gold_file",
        value=str(output_file)
    )
