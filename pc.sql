-- Power consumption database setup

CREATE DATABASE IF NOT EXISTS POWER_DB;
USE DATABASE POWER_DB;
USE SCHEMA PUBLIC;

-- Dimension: households
CREATE TABLE DIM_HOUSEHOLD (
    LCLid STRING PRIMARY KEY
);

-- Dimension: full timestamp grain (every 30 min)
CREATE TABLE DIM_DATETIME (
    datetime_id TIMESTAMP PRIMARY KEY,
    date_only DATE,
    hour_of_day INT,
    day_of_week STRING,
    month_name STRING
);

-- Dimension: date grain (day-level attributes)
CREATE TABLE DIM_DATE (
    date_only DATE PRIMARY KEY,
    day_of_week STRING,
    day_name_short STRING,
    month_name STRING,
    month_number INT,
    year INT,
    is_weekend BOOLEAN,
    day_type STRING
);

-- Fact table: one row per household per reading
CREATE TABLE FACT_CONSUMPTION (
    LCLid STRING REFERENCES DIM_HOUSEHOLD(LCLid),
    DateTime TIMESTAMP REFERENCES DIM_DATETIME(datetime_id),
    KWH_hh DOUBLE,
    date_only DATE REFERENCES DIM_DATE(date_only),
    hour_of_day INT
);

-- Pre-aggregated table: average consumption per household
CREATE TABLE AGG_AVG_CONSUMPTION (
    LCLid STRING,
    avg_consumption DOUBLE
);

-- Populate DIM_DATETIME (30 days, 48 half-hour slots/day)
INSERT INTO DIM_DATETIME (datetime_id, date_only, hour_of_day, day_of_week, month_name)
SELECT
    dt AS datetime_id,
    DATE(dt) AS date_only,
    HOUR(dt) AS hour_of_day,
    DAYNAME(dt) AS day_of_week,
    MONTHNAME(dt) AS month_name
FROM (
    SELECT
        DATEADD(MINUTE, SEQ4() * 30, '2015-06-01 00:00:00'::TIMESTAMP) AS dt
    FROM TABLE(GENERATOR(ROWCOUNT => 1440))  -- 1440 = 30 days x 48 half-hours/day
);

-- Populate DIM_DATE from DIM_DATETIME
INSERT INTO DIM_DATE (date_only, day_of_week, day_name_short, month_name, month_number, year, is_weekend, day_type)
SELECT DISTINCT
    date_only,
    day_of_week,
    LEFT(day_of_week, 3) AS day_name_short,
    month_name,
    MONTH(date_only) AS month_number,
    YEAR(date_only) AS year,
    CASE WHEN LEFT(day_of_week, 3) IN ('Sat', 'Sun') THEN TRUE ELSE FALSE END AS is_weekend,
    CASE WHEN LEFT(day_of_week, 3) IN ('Sat', 'Sun') THEN 'Weekend' ELSE 'Weekday' END AS day_type
FROM DIM_DATETIME;

-- Stage: connection between Snowflake and Azure Data Lake (curated container)
CREATE OR REPLACE STAGE azure_curated_stage
  URL = 'azure://powerconsumption2026.blob.core.windows.net/curated'
  CREDENTIALS = (AZURE_SAS_TOKEN = 'sv=2026-02-06&ss=b&srt=co&sp=rlx&se=2026-08-08T08:16:36Z&st=2026-07-07T00:01:36Z&spr=https&sig=vtyTGLGjqDipWG%2FGxDwqSztAZvwTXGHQhJGdWsOKMWQ%3D');

-- Load average-consumption data (CSV)
COPY INTO AGG_AVG_CONSUMPTION (LCLid, avg_consumption)
FROM (
    SELECT
        $1::STRING,
        $2::DOUBLE
    FROM @azure_curated_stage/avg_consumption_csv/
)
FILE_FORMAT = (
    TYPE = CSV
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
);

-- Load detailed consumption data (CSV)
COPY INTO FACT_CONSUMPTION (LCLid, DateTime, KWH_hh)
FROM (
    SELECT
        $1::STRING,
        $3::TIMESTAMP,
        $4::DOUBLE
    FROM @azure_curated_stage/cleaned_power_data_csv/
)
FILE_FORMAT = (
    TYPE = CSV
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
);

-- Load average-consumption data (JSON alternative source)
COPY INTO AGG_AVG_CONSUMPTION (LCLid, avg_consumption)
FROM (
    SELECT
        $1:LCLid::STRING,
        $1:avg_consumption::DOUBLE
    FROM @azure_curated_stage/json_avg_consumption/
)
FILE_FORMAT = (TYPE = JSON);

-- Backfill date_only / hour_of_day on FACT_CONSUMPTION from DateTime
UPDATE FACT_CONSUMPTION
SET date_only = DATE(DateTime),
    hour_of_day = HOUR(DateTime);

-- Populate DIM_HOUSEHOLD from whatever households actually appear in the fact/agg data
INSERT INTO DIM_HOUSEHOLD (LCLid)
SELECT DISTINCT LCLid FROM FACT_CONSUMPTION
WHERE LCLid NOT IN (SELECT LCLid FROM DIM_HOUSEHOLD);

INSERT INTO DIM_HOUSEHOLD (LCLid)
SELECT DISTINCT a.LCLid
FROM AGG_AVG_CONSUMPTION a
LEFT JOIN DIM_HOUSEHOLD h ON a.LCLid = h.LCLid
WHERE h.LCLid IS NULL;

-- Row-count check across all tables
SELECT 'FACT_CONSUMPTION' AS table_name, COUNT(*) AS row_count FROM FACT_CONSUMPTION
UNION ALL
SELECT 'AGG_AVG_CONSUMPTION', COUNT(*) FROM AGG_AVG_CONSUMPTION
UNION ALL
SELECT 'DIM_HOUSEHOLD', COUNT(*) FROM DIM_HOUSEHOLD
UNION ALL
SELECT 'DIM_DATETIME', COUNT(*) FROM DIM_DATETIME
UNION ALL
SELECT 'DIM_DATE', COUNT(*) FROM DIM_DATE;