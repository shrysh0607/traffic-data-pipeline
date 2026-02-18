import os
import snowflake.connector
import pandas as pd
from snowflake.connector.pandas_tools import write_pandas
from airflow.hooks.base import BaseHook


def load_gold_to_snowflake(**context):
    
    gold_file = context["ti"].xcom_pull(
    key="gold_file",
    task_ids="gold_aggregate"
    )

    if not gold_file:
        raise ValueError("Gold file not found in xcom")
    
    execution_date = context["data_interval_start"].strftime("%Y-%m-%d %H:%M:%S")
    
    conn = BaseHook.get_connection("traffic_snowflake")
    
    sf_conn = snowflake.connector.connect(
        user=conn.login,
        password=conn.password,
        account=conn.extra_dejson["account"],
        warehouse=conn.extra_dejson.get("warehouse"),
        database=conn.extra_dejson.get("database"),
        schema=conn.schema,
        role=conn.extra_dejson.get("role")
    )

    cursor = sf_conn.cursor()
    

    try:
        df = pd.read_csv(gold_file)
        
        success, nchunks, nrows, _ = write_pandas(
            conn,
            df,
            table_name="TRAFFIC_GOLD_STAGE"
        )

        if not success:
            raise Exception("Failed to load data into staging table.")

        print(f"Successfully loaded {nrows} rows into staging table.")

        merge_sql = """
        MERGE INTO TRAFFIC_GOLD_AREA_HISTORY AS TARGET
        USING TRAFFIC_GOLD_STAGE AS SOURCE
        ON TARGET.EXECUTION_DATE = SOURCE.EXECUTION_DATE
           AND TARGET.AREA = SOURCE.AREA

        WHEN MATCHED THEN UPDATE SET
            TARGET.CURRENT_SPEED = SOURCE.CURRENT_SPEED,
            TARGET.FREE_FLOW_SPEED = SOURCE.FREE_FLOW_SPEED,
            TARGET.CONGESTION_PCT = SOURCE.CONGESTION_PCT,
            TARGET.CONGESTION_CATEGORY = SOURCE.CONGESTION_CATEGORY,
            TARGET.DELAY_TIME = SOURCE.DELAY_TIME,
            TARGET.DELAY_CATEGORY = SOURCE.DELAY_CATEGORY,
            TARGET.CONGESTION_RANK = SOURCE.CONGESTION_RANK,
            TARGET.ROADCLOSURE = SOURCE.ROADCLOSURE,
            TARGET.EXECUTION_TIMESTAMP = SOURCE.EXECUTION_TIMESTAMP,
            TARGET.UPDATED_AT = CURRENT_TIMESTAMP()

        WHEN NOT MATCHED THEN INSERT (
            EXECUTION_DATE,
            EXECUTION_TIMESTAMP,
            AREA,
            CURRENT_SPEED,
            FREE_FLOW_SPEED,
            CONGESTION_PCT,
            CONGESTION_CATEGORY,
            DELAY_TIME,
            DELAY_CATEGORY,
            CONGESTION_RANK,
            ROADCLOSURE,
            CREATED_AT
        )
        VALUES (
            SOURCE.EXECUTION_DATE,
            SOURCE.EXECUTION_TIMESTAMP,
            SOURCE.AREA,
            SOURCE.CURRENT_SPEED,
            SOURCE.FREE_FLOW_SPEED,
            SOURCE.CONGESTION_PCT,
            SOURCE.CONGESTION_CATEGORY,
            SOURCE.DELAY_TIME,
            SOURCE.DELAY_CATEGORY,
            SOURCE.CONGESTION_RANK,
            SOURCE.ROADCLOSURE,
            CURRENT_TIMESTAMP()
        );
        """

        cursor.execute(merge_sql)
        print("MERGE operation completed successfully.")

        cursor.execute("TRUNCATE TABLE TRAFFIC_GOLD_STAGE")
        print("Staging table cleaned.")

    except Exception as e:
        print("Error occurred:", e)
        raise

    finally:
        cursor.close()
        sf_conn.close()
        print("Snowflake connection closed.")


##if __name__ == "__main__":
#    load_gold_to_snowflake()
