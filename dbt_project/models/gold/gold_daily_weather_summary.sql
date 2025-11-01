{{ config(materialized='table') }}

WITH silver_data AS (
    SELECT * FROM {{ ref('silver_weather_observations') }}
)

SELECT
    state,
    observation_date,
    
    -- Temperature statistics (Fahrenheit)
    COUNT(*) AS observation_count,
    COUNT(DISTINCT station_id) AS station_count,
    ROUND(AVG(temperature_f), 2) AS avg_temperature_f,
    ROUND(MIN(temperature_f), 2) AS min_temperature_f,
    ROUND(MAX(temperature_f), 2) AS max_temperature_f,
    ROUND(MAX(temperature_f) - MIN(temperature_f), 2) AS temperature_range_f,
    
    -- Humidity statistics
    ROUND(AVG(humidity_percent), 2) AS avg_humidity_percent,
    
    -- Wind statistics (MPH)
    ROUND(AVG(wind_speed_mph), 2) AS avg_wind_speed_mph,
    ROUND(MAX(wind_gust_mph), 2) AS max_wind_gust_mph,
    
    -- Pressure statistics
    ROUND(AVG(barometric_pressure_inhg), 2) AS avg_pressure_inhg,
    
    -- Precipitation
    ROUND(SUM(precipitation_last_hour_in), 2) AS total_precipitation_in,
    
    -- Comfort metrics
    ROUND(AVG(heat_index_f), 2) AS avg_heat_index_f,
    ROUND(AVG(wind_chill_f), 2) AS avg_wind_chill_f,
    
    -- Metadata
    MAX(extracted_at) AS last_updated_at

FROM silver_data
GROUP BY 
    state,
    observation_date
ORDER BY 
    observation_date DESC,
    state