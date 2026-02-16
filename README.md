**OVERVIEW:**

In this project, we build an end to end data pipeline using Apache Airflow, Python, Pandas, SQL, Snowflake, and Github to ingest real time traffic flow information from the Tontos Traffic Flow API. The pipeline follows the Medallion Architecture (Bronze Silver - Gold), whereas

1. Bronze Layer stores raw API responses in Snowflake
2. Silver Layer cleans, flattens, and transforms theJSON structure
3. Gold Layer prepares analytics-ready tables for reporting

Apache Airflow orchestrates the entire workflow, automatically extracting data from the TomTom API, processing it using Python/Pandas, and loading it into Snowflake. The final datasets are analyzed and visualized using Snowsight, enabling insights into live road traffic patterns, congestion levels, and flow metrics.

This project demonstrates a complete modern-data-stack solution integrating API ingestion Airflow orchestration Snowflake warehousing - Analytica visualization.

**ARCHITECTURE:**

![Airflow_project1](https://github.com/user-attachments/assets/c86e19d2-5a04-4431-9071-7f36c73ada38)

**KEY COMPONENTS:**

1. API Layer --> Provides real-time traffic flow metrics
2. Airflow DAG --> Automates extraction, transformation, and loading
3. Snowflake --> Stores & processes data across 3 layers
4. Snowsight --> Final analysis and dashboards

**TECH STACK:**

_Languages & Libraries_

1. Python 
2. Pandas 
3. Requests (API calls) 
4. JS0N Processing

_Orchestration_

1. Apache Airflow
2. Airflow Operators (PythonOperator, SnowflakeOperator)

_Cloud Data Warehouse_

1. Snowflake
2. Snowflake Stages, Tables, and Tasks
3. Snowflake VARIANT for JS0N

_Version Control_

Git & GitHub

_Architecture_

Medallion Architecture (Bronze, Silver, Gold)

**FEATURES:**

1. Automated Data Pipeline orchestrated using Airflow
2. Real-time API ingestion from TomTom Traffic Flow API
3. Bronze Layer: Stores raw JSON in Snowflake
4. Silver Layer: Cleans & structures nested JSON 
5. Gold Layer: Business-level KPIs for analytics
6. Built on Snowflake sunnorting scalable storage and compute
7. Snowsight dashboards for Visualizations
8. Incremental Loads
9. Error handling, retry logic, data validation

**PROJECT STRUCTURE:**

<img width="691" height="339" alt="image" src="https://github.com/user-attachments/assets/9e280c96-4382-405f-b8c9-ecef23c14f63" />






