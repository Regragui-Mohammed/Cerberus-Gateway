SELECT DISTINCT ON (tenant_id, device_id, timestamp)
		timestamp,
 		tenant_id,
 		device_id,
 		temperature,
 		pressure,
 		status,
 		metadata ->> 'firmware' as firmware,
 		metadata ->> 'zone' as zone
FROM {{ source('cerberus_raw', 'telemetry') }}
ORDER BY tenant_id, device_id, timestamp, ingested_at DESC
