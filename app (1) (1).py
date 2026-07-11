"""
Power Consumption - Streamlit companion app
Two tabs:
  1) Analytics   - queries Snowflake directly for household-level exploration,
                    filtering, and a simple trend forecast
  2) Pipeline monitor - polls the Airflow REST API for the latest DAG run status

Credentials are read from Streamlit secrets (.streamlit/secrets.toml), never
hardcoded. See secrets.toml.example in this folder for the expected format.
"""

import altair as alt
import numpy as np
import pandas as pd
import requests
import streamlit as st

st.set_page_config(page_title="Power Consumption Dashboard", layout="wide")


# ---- Snowflake connection -------------------------------------------------
@st.cache_resource
def get_snowflake_connection():
    import snowflake.connector

    cfg = st.secrets["snowflake"]
    return snowflake.connector.connect(
        account=cfg["account"],
        user=cfg["user"],
        password=cfg["password"],
        warehouse=cfg["warehouse"],
        database=cfg["database"],
        schema=cfg.get("schema", "PUBLIC"),
        role=cfg.get("role"),
    )


@st.cache_data(ttl=300)
def load_fact_data():
    conn = get_snowflake_connection()
    query = """
        SELECT f.LCLid, f.DateTime, f.KWH_hh, f.date_only, f.hour_of_day,
               d.day_of_week, d.is_weekend, d.day_type
        FROM FACT_CONSUMPTION f
        LEFT JOIN DIM_DATE d ON f.date_only = d.date_only
    """
    df = pd.read_sql(query, conn)
    # Snowflake returns unquoted identifiers in UPPERCASE regardless of how
    # they're written in the query, so normalize to the names the rest of
    # this app expects.
    df.columns = [c.upper() for c in df.columns]
    df = df.rename(
        columns={
            "LCLID": "LCLid",
            "DATETIME": "DateTime",
            "KWH_HH": "KWH_hh",
            "DATE_ONLY": "date_only",
            "HOUR_OF_DAY": "hour_of_day",
            "DAY_OF_WEEK": "day_of_week",
            "IS_WEEKEND": "is_weekend",
            "DAY_TYPE": "day_type",
        }
    )
    return df


@st.cache_data(ttl=300)
def load_agg_data():
    conn = get_snowflake_connection()
    df = pd.read_sql("SELECT LCLid, avg_consumption FROM AGG_AVG_CONSUMPTION", conn)
    df.columns = [c.upper() for c in df.columns]
    df = df.rename(columns={"LCLID": "LCLid", "AVG_CONSUMPTION": "avg_consumption"})
    return df


@st.cache_data(ttl=300)
def load_households():
    conn = get_snowflake_connection()
    df = pd.read_sql("SELECT LCLid FROM DIM_HOUSEHOLD ORDER BY LCLid", conn)
    df.columns = [c.upper() for c in df.columns]
    df = df.rename(columns={"LCLID": "LCLid"})
    return df


# ---- Airflow REST API -----------------------------------------------------
def get_airflow_dag_runs(base_url, dag_id, user, password, limit=10):
    url = f"{base_url}/api/v1/dags/{dag_id}/dagRuns"
    params = {"limit": limit, "order_by": "-execution_date"}
    resp = requests.get(url, params=params, auth=(user, password), timeout=10)
    resp.raise_for_status()
    return resp.json().get("dag_runs", [])


def get_airflow_task_instances(base_url, dag_id, dag_run_id, user, password):
    url = f"{base_url}/api/v1/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances"
    resp = requests.get(url, auth=(user, password), timeout=10)
    resp.raise_for_status()
    return resp.json().get("task_instances", [])


STATE_COLORS = {
    "success": "🟢",
    "failed": "🔴",
    "running": "🔵",
    "upstream_failed": "🟠",
    "queued": "⚪",
    "up_for_retry": "🟡",
    "skipped": "⚫",
}


# ---- Layout -----------------------------------------------------------------
st.title("Power consumption pipeline dashboard")

tab_analytics, tab_monitor = st.tabs(["Analytics", "Pipeline monitor"])

# --- Tab 1: Analytics --------------------------------------------------------
with tab_analytics:
    try:
        fact_df = load_fact_data()
        agg_df = load_agg_data()
        households_df = load_households()
    except Exception as e:
        st.error(f"Could not load data from Snowflake: {e}")
        st.stop()

    fact_df["DateTime"] = pd.to_datetime(fact_df["DateTime"])
    fact_df["date_only"] = pd.to_datetime(fact_df["date_only"])

    col1, col2 = st.columns([1, 3])
    with col1:
        selected_households = st.multiselect(
            "Households",
            options=households_df["LCLid"].tolist(),
            default=households_df["LCLid"].tolist(),
        )
        date_min = fact_df["date_only"].min()
        date_max = fact_df["date_only"].max()
        date_range = st.date_input("Date range", value=(date_min, date_max))
        weekend_filter = st.radio("Day type", ["All", "Weekday", "Weekend"], horizontal=True)

    filtered = fact_df[fact_df["LCLid"].isin(selected_households)]
    if isinstance(date_range, tuple) and len(date_range) == 2:
        start, end = pd.to_datetime(date_range[0]), pd.to_datetime(date_range[1])
        filtered = filtered[(filtered["date_only"] >= start) & (filtered["date_only"] <= end)]
    if weekend_filter != "All":
        filtered = filtered[filtered["day_type"] == weekend_filter]

    with col2:
        m1, m2, m3 = st.columns(3)
        m1.metric("Total consumption (kWh)", f"{filtered['KWH_hh'].sum():,.1f}")
        m2.metric("Avg reading (kWh)", f"{filtered['KWH_hh'].mean():.3f}" if len(filtered) else "—")
        m3.metric("Households selected", len(selected_households))

    st.subheader("Consumption trend over time")
    trend = filtered.groupby(filtered["date_only"].dt.date)["KWH_hh"].sum().reset_index()
    trend.columns = ["date", "total_kwh"]
    if len(trend) > 1:
        chart = alt.Chart(trend).mark_line(point=True).encode(
            x="date:T", y="total_kwh:Q", tooltip=["date:T", "total_kwh:Q"]
        )
        st.altair_chart(chart, use_container_width=True)
    else:
        st.info("Not enough data points for the selected filters.")

    st.subheader("Average consumption per household")
    agg_filtered = agg_df[agg_df["LCLid"].isin(selected_households)].sort_values(
        "avg_consumption", ascending=False
    )
    bar = alt.Chart(agg_filtered).mark_bar().encode(
        x=alt.X("LCLid:N", sort="-y"), y="avg_consumption:Q", tooltip=["LCLid", "avg_consumption"]
    )
    st.altair_chart(bar, use_container_width=True)

    st.subheader("Simple trend forecast (next 7 days)")
    if len(trend) >= 5:
        trend_sorted = trend.sort_values("date").reset_index(drop=True)
        x = np.arange(len(trend_sorted))
        y = trend_sorted["total_kwh"].values
        coeffs = np.polyfit(x, y, 1)  # naive linear trend
        future_x = np.arange(len(trend_sorted), len(trend_sorted) + 7)
        future_y = np.polyval(coeffs, future_x)
        future_dates = pd.date_range(
            trend_sorted["date"].max() + pd.Timedelta(days=1), periods=7
        )
        forecast_df = pd.DataFrame({"date": future_dates, "total_kwh": future_y, "type": "forecast"})
        actual_df = trend_sorted.assign(type="actual")
        combined = pd.concat([actual_df, forecast_df], ignore_index=True)
        forecast_chart = alt.Chart(combined).mark_line(point=True).encode(
            x="date:T", y="total_kwh:Q", color="type:N", strokeDash="type:N"
        )
        st.altair_chart(forecast_chart, use_container_width=True)
        st.caption("Naive linear-regression projection - for illustration only, not a production forecast.")
    else:
        st.info("Need at least 5 days of data to compute a trend forecast.")

# --- Tab 2: Pipeline monitor --------------------------------------------------
with tab_monitor:
    st.caption("Reads live status from the Airflow REST API.")
    af_cfg = st.secrets.get("airflow", {})
    base_url = af_cfg.get("base_url", "http://localhost:8080")
    dag_id = af_cfg.get("dag_id", "power_consumption_pipeline")
    af_user = af_cfg.get("user", "")
    af_password = af_cfg.get("password", "")

    if st.button("Refresh status"):
        st.cache_data.clear()

    try:
        runs = get_airflow_dag_runs(base_url, dag_id, af_user, af_password, limit=10)
    except Exception as e:
        st.error(f"Could not reach Airflow API at {base_url}: {e}")
        runs = []

    if runs:
        latest = runs[0]
        st.subheader(f"Latest run: {latest['dag_run_id']}")
        state_icon = STATE_COLORS.get(latest["state"], "⚪")
        st.write(f"{state_icon} State: **{latest['state']}**  |  Execution date: {latest['execution_date']}")

        try:
            tasks = get_airflow_task_instances(
                base_url, dag_id, latest["dag_run_id"], af_user, af_password
            )
            task_df = pd.DataFrame(
                [{"task_id": t["task_id"], "state": t["state"]} for t in tasks]
            )
            task_df["status"] = task_df["state"].map(lambda s: STATE_COLORS.get(s, "⚪") + " " + str(s))
            st.table(task_df[["task_id", "status"]])
        except Exception as e:
            st.warning(f"Could not load task instances: {e}")

        st.subheader("Run history")
        history_df = pd.DataFrame(
            [{"run_id": r["dag_run_id"], "state": r["state"], "execution_date": r["execution_date"]} for r in runs]
        )
        history_df["status"] = history_df["state"].map(lambda s: STATE_COLORS.get(s, "⚪") + " " + str(s))
        st.table(history_df[["run_id", "execution_date", "status"]])
    else:
        st.info("No DAG runs found yet, or Airflow API is unreachable.")