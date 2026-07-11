from __future__ import annotations

import io
import random
from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.providers.microsoft.azure.hooks.wasb import WasbHook
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

AZURE_CONN_ID = "azure_data_lake_default"
SNOWFLAKE_CONN_ID = "snowflake_default"

STORAGE_ACCOUNT = "powerconsumption2026"

RAW_CONTAINER = "raw"
RAW_PREFIX = "simulated"

CURATED_CONTAINER = "curated"
CURATED_PREFIX = "simulated_output"

NUM_HOUSEHOLDS = 10
READINGS_PER_DAY = 48 
SNOWFLAKE_DATABASE = "POWER_DB"
SNOWFLAKE_WAREHOUSE = "COMPUTE_WH"
SNOWFLAKE_SCHEMA = "PUBLIC"  

EMAIL_TO = "rovyhassan212@gmail.com" 


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}


def make_lclid(household_num: int) -> str:
    """Builds an LCLid-style household identifier, e.g. MAC000001."""
    return f"MAC{household_num:06d}"


# Task 1: Generate simulated data
def generate_simulated_data(**context):
    ds = context["ds"]  # execution date, e.g. 2026-07-09
    rows = []
    base_time = datetime.strptime(ds, "%Y-%m-%d")

    for household_num in range(1, NUM_HOUSEHOLDS + 1):
        lclid = make_lclid(household_num)
        baseline = random.uniform(0.3, 2.5)  # kWh baseline per household
        for reading_idx in range(READINGS_PER_DAY):
            ts = base_time + timedelta(minutes=30 * reading_idx)
            # simulate daily usage curve + noise, occasionally inject bad values
            noise = random.gauss(0, 0.15)
            consumption = max(0, baseline + noise)
            if random.random() < 0.01:  # ~1% corrupted readings
                consumption = -1  # invalid reading to be cleaned later
            rows.append(
                {
                    "LCLid": lclid,
                    "DateTime": ts.isoformat(),
                    "KWH_hh": round(consumption, 4),
                }
            )

    df = pd.DataFrame(rows)
    csv_buffer = df.to_csv(index=False)

    # push raw CSV content (small enough for demo) through XCom
    context["ti"].xcom_push(key="raw_csv", value=csv_buffer)
    context["ti"].xcom_push(key="file_date", value=ds)
    print(f"Generated {len(df)} rows for {NUM_HOUSEHOLDS} households on {ds}")


# Task 2: Upload raw data to Azure Data Lake (raw/simulated/)
def upload_raw_to_adls(**context):
    ti = context["ti"]
    raw_csv = ti.xcom_pull(task_ids="generate_simulated_data", key="raw_csv")
    file_date = ti.xcom_pull(task_ids="generate_simulated_data", key="file_date")

    blob_name = f"{RAW_PREFIX}/consumption_{file_date}.csv"

    hook = WasbHook(wasb_conn_id=AZURE_CONN_ID)
    hook.upload(
        container_name=RAW_CONTAINER,
        blob_name=blob_name,
        data=raw_csv,
        overwrite=True,
    )
    print(f"Uploaded raw data to {RAW_CONTAINER}/{blob_name} on account {STORAGE_ACCOUNT}")

    ti.xcom_push(key="raw_blob_name", value=blob_name)


# Task 3: Clean & aggregate (pandas acting as a lightweight Spark job)
def clean_and_aggregate(**context):
    ti = context["ti"]
    raw_csv = ti.xcom_pull(task_ids="generate_simulated_data", key="raw_csv")
    file_date = ti.xcom_pull(task_ids="generate_simulated_data", key="file_date")

    df = pd.read_csv(io.StringIO(raw_csv))

    # Cleaning 
    before = len(df)
    df = df[df["KWH_hh"] >= 0] 
    df = df.dropna()
    df["DateTime"] = pd.to_datetime(df["DateTime"])
    after = len(df)
    print(f"Cleaning: dropped {before - after} invalid rows out of {before}")

    # Aggregation: average consumption per household 
    agg_df = (
        df.groupby("LCLid")["KWH_hh"]
        .mean()
        .reset_index()
        .rename(columns={"KWH_hh": "avg_consumption"})
    )

    fact_csv = df.to_csv(index=False)
    agg_csv = agg_df.to_csv(index=False)

    ti.xcom_push(key="fact_csv", value=fact_csv)
    ti.xcom_push(key="agg_csv", value=agg_csv)
    ti.xcom_push(key="file_date", value=file_date)
    print(f"Aggregated into {len(agg_df)} household-level rows")


# Task 4: Upload curated data to Azure Data Lake (curated/simulated_output/)
def upload_curated_to_adls(**context):
    ti = context["ti"]
    fact_csv = ti.xcom_pull(task_ids="clean_and_aggregate", key="fact_csv")
    agg_csv = ti.xcom_pull(task_ids="clean_and_aggregate", key="agg_csv")
    file_date = ti.xcom_pull(task_ids="clean_and_aggregate", key="file_date")

    hook = WasbHook(wasb_conn_id=AZURE_CONN_ID)

    fact_blob = f"{CURATED_PREFIX}/fact_consumption_{file_date}.csv"
    agg_blob = f"{CURATED_PREFIX}/agg_avg_consumption_{file_date}.csv"

    hook.upload(container_name=CURATED_CONTAINER, blob_name=fact_blob, data=fact_csv, overwrite=True)
    hook.upload(container_name=CURATED_CONTAINER, blob_name=agg_blob, data=agg_csv, overwrite=True)

    print(f"Uploaded curated fact data to {CURATED_CONTAINER}/{fact_blob}")
    print(f"Uploaded curated aggregate data to {CURATED_CONTAINER}/{agg_blob}")


# Task 5: Load into Snowflake (DIM_HOUSEHOLD, FACT_CONSUMPTION, AGG_AVG_CONSUMPTION)
def create_snowflake_objects(**context):
    hook = SnowflakeHook(
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        database=SNOWFLAKE_DATABASE,
        warehouse=SNOWFLAKE_WAREHOUSE,
        schema=SNOWFLAKE_SCHEMA,
    )

    ddl_statements = [
        f"""
        CREATE TABLE IF NOT EXISTS {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.DIM_HOUSEHOLD (
            LCLid STRING PRIMARY KEY
        );
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.FACT_CONSUMPTION (
            LCLid STRING,
            DateTime TIMESTAMP_NTZ,
            KWH_hh FLOAT
        );
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.AGG_AVG_CONSUMPTION (
            LCLid STRING,
            avg_consumption FLOAT
        );
        """,
    ]
    for stmt in ddl_statements:
        hook.run(stmt)
    print("Snowflake tables verified/created")


def load_dim_household(**context):
    hook = SnowflakeHook(
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        database=SNOWFLAKE_DATABASE,
        warehouse=SNOWFLAKE_WAREHOUSE,
        schema=SNOWFLAKE_SCHEMA,
    )
    rows = [(make_lclid(household_num),) for household_num in range(1, NUM_HOUSEHOLDS + 1)]
    merge_sql = f"""
        MERGE INTO {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.DIM_HOUSEHOLD AS tgt
        USING (SELECT %s AS LCLid) AS src
        ON tgt.LCLid = src.LCLid
        WHEN NOT MATCHED THEN
            INSERT (LCLid) VALUES (src.LCLid);
    """
    for r in rows:
        hook.run(merge_sql, parameters=r)
    print(f"Loaded/merged {len(rows)} rows into DIM_HOUSEHOLD")


def load_fact_and_agg_tables(**context):
    ti = context["ti"]
    fact_csv = ti.xcom_pull(task_ids="clean_and_aggregate", key="fact_csv")
    agg_csv = ti.xcom_pull(task_ids="clean_and_aggregate", key="agg_csv")

    fact_df = pd.read_csv(io.StringIO(fact_csv))
    agg_df = pd.read_csv(io.StringIO(agg_csv))

    fact_df.columns = [c.upper() for c in fact_df.columns]
    agg_df.columns = [c.upper() for c in agg_df.columns]

    hook = SnowflakeHook(
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        database=SNOWFLAKE_DATABASE,
        warehouse=SNOWFLAKE_WAREHOUSE,
        schema=SNOWFLAKE_SCHEMA,
    )
    conn = hook.get_conn()

    from snowflake.connector.pandas_tools import write_pandas

    write_pandas(
        conn,
        fact_df,
        table_name="FACT_CONSUMPTION",
        schema=SNOWFLAKE_SCHEMA,
        database=SNOWFLAKE_DATABASE,
    )
    write_pandas(
        conn,
        agg_df,
        table_name="AGG_AVG_CONSUMPTION",
        schema=SNOWFLAKE_SCHEMA,
        database=SNOWFLAKE_DATABASE,
    )
    print(f"Loaded {len(fact_df)} rows into FACT_CONSUMPTION")
    print(f"Loaded {len(agg_df)} rows into AGG_AVG_CONSUMPTION")


with DAG(
    dag_id="power_consumption_pipeline",
    description="Simulated power consumption pipeline: ADLS raw -> curated -> Snowflake",
    default_args=default_args,
    start_date=datetime(2026, 7, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["power", "simulation", "azure", "snowflake"],
) as dag:

    t1_generate = PythonOperator(
        task_id="generate_simulated_data",
        python_callable=generate_simulated_data,
    )

    t2_upload_raw = PythonOperator(
        task_id="upload_raw_to_adls",
        python_callable=upload_raw_to_adls,
    )

    t3_clean_aggregate = PythonOperator(
        task_id="clean_and_aggregate",
        python_callable=clean_and_aggregate,
    )

    t4_upload_curated = PythonOperator(
        task_id="upload_curated_to_adls",
        python_callable=upload_curated_to_adls,
    )

    t5_create_snowflake_objects = PythonOperator(
        task_id="create_snowflake_objects",
        python_callable=create_snowflake_objects,
    )

    t6_load_dim_household = PythonOperator(
        task_id="load_dim_household",
        python_callable=load_dim_household,
    )

    t7_load_fact_and_agg = PythonOperator(
        task_id="load_fact_and_agg_tables",
        python_callable=load_fact_and_agg_tables,
    )

    t8_send_success_email = EmailOperator(
        task_id="send_success_email",
        to=EMAIL_TO,
        subject="Power Consumption Pipeline - Data Saved Successfully ({{ ds }})",
        html_content="""
            <h3>Power Consumption Pipeline - SUCCESS</h3>
            <p>Run date: {{ ds }}</p>
            <ul>
                <li>Raw data saved to: raw/simulated/</li>
                <li>Curated data saved to: curated/simulated_output/</li>
                <li>Snowflake tables loaded: DIM_HOUSEHOLD, FACT_CONSUMPTION, AGG_AVG_CONSUMPTION</li>
            </ul>
            <p>Pipeline completed without errors.</p>
        """,
        trigger_rule="all_success",
    )

    t1_generate >> t2_upload_raw
    t2_upload_raw >> t3_clean_aggregate >> t4_upload_curated
    t4_upload_curated >> t5_create_snowflake_objects
    t5_create_snowflake_objects >> t6_load_dim_household >> t7_load_fact_and_agg
    t7_load_fact_and_agg >> t8_send_success_email