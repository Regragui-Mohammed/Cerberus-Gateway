{{ config(
    materialized='incremental',
    unique_key=['tenant_id', 'device_id', 'bucket_hour'],
    incremental_strategy='delete+insert'
) }}
SELECT  tenant_id,
	device_id,
	time_bucket('1 hour', timestamp) AS bucket_hour,
	COUNT(*) AS reading_count,
	AVG(temperature) AS temp_mean,
	STDDEV_SAMP(temperature) AS temp_stddev,
	MAX(temperature) - MIN(temperature) AS temp_swing,
	AVG(pressure) AS pressure_mean,
	STDDEV_SAMP(pressure) AS pressure_stddev,
	COUNT(*) FILTER (WHERE status != 'OK') AS non_ok_count
FROM {{ ref('stg_telemetry') }}
{% if is_incremental() %}
 WHERE timestamp >= (
     SELECT COALESCE(MAX(bucket_hour) - INTERVAL '2 hours', '1970-01-01'::timestamptz)
     FROM {{ this }}
 )
{% endif %}
GROUP BY 1, 2, 3
