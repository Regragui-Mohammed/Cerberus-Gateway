#!/usr/bin/env bash
set -euo pipefail

TENANT_ID="${1:?Usage: $0 <tenant_id>}"

# Security check: allow only alphanumeric, underscore, and hyphen
if [[ ! "$TENANT_ID" =~ ^[a-zA-Z0-9_-]+$ ]]; then
    echo "[ERROR] Invalid tenant_id format: $TENANT_ID"
    exit 1
fi

echo "=== Starting GDPR Article 17 Right-to-Erasure Purge for: $TENANT_ID ==="

# [1/3] Purge from TimescaleDB (Raw + Analytics Marts)
echo "[1/3] Deleting records from TimescaleDB..."
docker exec cerberus-timescaledb psql -U cerberus_user -d cerberus_db -v ON_ERROR_STOP=1 -c "
    DELETE FROM public.telemetry WHERE tenant_id = '${TENANT_ID}';
    DELETE FROM analytics.mart_sensor_hourly_features WHERE tenant_id = '${TENANT_ID}';
"

# [2/3] Purge from Redis 7 (Rate Limiter bucket)
echo "[2/3] Deleting rate-limiter state from Redis..."
docker exec cerberus-redis redis-cli DEL "cerberus:ratelimit:${TENANT_ID}" >/dev/null

# [3/3] Purge Hive-partitioned Parquet files & DVC cache/remote
echo "[3/3] Deleting Parquet partitions and running DVC garbage collection..."
if [ -d "data/snapshots" ]; then
    find data/snapshots -type f -name "tenant=${TENANT_ID}.parquet" -delete
    find data/snapshots -type d -empty -delete
fi

mkdir -p data/snapshots
dvc add data/snapshots
dvc gc -w -c -f

echo "=== GDPR Purge Completed: All data for '$TENANT_ID' permanently erased ==="
