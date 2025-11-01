{{ config(materialized='view') }}

-- Read all parquet files from bronze layer
SELECT
    station_id,
    timestamp,
    text_description,
    temperature_c,
    dewpoint_c,
    wind_direction,
    wind_speed_kmh,
    wind_gust_kmh,
    barometric_pressure_pa,
    visibility_m,
    humidity_percent,
    precipitation_last_hour_mm,
    heat_index_c,
    wind_chill_c,
    extracted_at
FROM read_parquet('/opt/airflow/data/bronze/weather_observations_*.parquet')