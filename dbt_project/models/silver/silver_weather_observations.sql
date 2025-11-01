{{ config(materialized='table') }}

WITH source_data AS (
    SELECT * FROM {{ ref('bronze_weather_observations_raw') }}
),

cleaned_data AS (
    SELECT
        station_id,
        state,  -- Added state field
        CAST(timestamp AS TIMESTAMP) AS observation_timestamp,
        text_description,
        
        -- Temperature conversions (Celsius to Fahrenheit)
        temperature_c,
        ROUND((temperature_c * 9/5) + 32, 2) AS temperature_f,
        
        dewpoint_c,
        ROUND((dewpoint_c * 9/5) + 32, 2) AS dewpoint_f,
        
        -- Wind data
        wind_direction,
        wind_speed_kmh,
        ROUND(wind_speed_kmh * 0.621371, 2) AS wind_speed_mph,
        wind_gust_kmh,
        ROUND(wind_gust_kmh * 0.621371, 2) AS wind_gust_mph,
        
        -- Atmospheric pressure conversion (Pascals to inHg)
        barometric_pressure_pa,
        ROUND(barometric_pressure_pa * 0.0002953, 2) AS barometric_pressure_inhg,
        
        -- Visibility conversion (meters to miles)
        visibility_m,
        ROUND(visibility_m * 0.000621371, 2) AS visibility_miles,
        
        -- Humidity
        humidity_percent,
        
        -- Precipitation conversion (mm to inches)
        precipitation_last_hour_mm,
        ROUND(precipitation_last_hour_mm * 0.0393701, 2) AS precipitation_last_hour_in,
        
        -- Heat index and wind chill
        heat_index_c,
        ROUND((heat_index_c * 9/5) + 32, 2) AS heat_index_f,
        wind_chill_c,
        ROUND((wind_chill_c * 9/5) + 32, 2) AS wind_chill_f,
        
        -- Metadata
        extracted_at,
        CAST(SUBSTRING(timestamp, 1, 10) AS DATE) AS observation_date,
        EXTRACT(HOUR FROM CAST(timestamp AS TIMESTAMP)) AS observation_hour,
        EXTRACT(DOW FROM CAST(timestamp AS TIMESTAMP)) AS day_of_week,
        
        -- Data quality flags
        CASE 
            WHEN temperature_c IS NULL THEN FALSE
            WHEN temperature_c < -50 OR temperature_c > 60 THEN FALSE
            ELSE TRUE
        END AS is_valid_temperature,
        
        CASE
            WHEN humidity_percent IS NULL THEN FALSE
            WHEN humidity_percent < 0 OR humidity_percent > 100 THEN FALSE
            ELSE TRUE
        END AS is_valid_humidity
        
    FROM source_data
)

SELECT 
    *,
    -- Add row hash for deduplication
    MD5(CONCAT(station_id, observation_timestamp)) AS observation_id
FROM cleaned_data
WHERE is_valid_temperature = TRUE