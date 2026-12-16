#!/usr/bin/env bash
set -euo pipefail

TENANT_ID="${1:?Usage: $0 <tenant_id>}"
STREAM_KEY="${STREAM_KEY:-cerberus:telemetry:stream}"

# Security check: allow only alphanumeric, underscore, and hyphen
if [[ ! "$TENANT_ID" =~ ^[a-zA-Z0-9_-]+$ ]]; then
    echo "[ERROR] Invalid tenant_id format: $TENANT_ID"
    exit 1
fi

PYTHON_BIN="python3"
if [ -x "./venv/bin/python" ]; then
    PYTHON_BIN="./venv/bin/python"
fi

DVC_BIN="dvc"
if [ -x "./venv/bin/dvc" ]; then
    DVC_BIN="./venv/bin/dvc"
fi

echo "=== Starting GDPR Article 17 Right-to-Erasure Purge for: $TENANT_ID ==="

# [1/4] Purge from TimescaleDB (Raw + Analytics Marts)
echo "[1/4] Deleting records from TimescaleDB..."
docker exec -i cerberus-timescaledb psql -U cerberus_user -d cerberus_db -v ON_ERROR_STOP=1 -v tenant_id="$TENANT_ID" <<'SQL'
DELETE FROM public.telemetry WHERE tenant_id = :'tenant_id';
SELECT format(
    'DELETE FROM analytics.mart_sensor_hourly_features WHERE tenant_id = %L;',
    :'tenant_id'
)
WHERE to_regclass('analytics.mart_sensor_hourly_features') IS NOT NULL \gexec
SQL

# [2/4] Purge from Redis 7 (Rate Limiter bucket + buffered Stream entries + AOF rewrite)
echo "[2/4] Deleting rate-limiter state and buffered stream entries from Redis..."
docker exec cerberus-redis redis-cli DEL "cerberus:ratelimit:${TENANT_ID}" >/dev/null
PURGE_LUA='
local stream_key = KEYS[1]
local target_tenant = ARGV[1]
local entries = redis.call("XRANGE", stream_key, "-", "+")
local deleted = 0
for _, entry in ipairs(entries) do
    local msg_id = entry[1]
    local fields = entry[2]
    for i = 1, #fields, 2 do
        if fields[i] == "tenant_id" and fields[i + 1] == target_tenant then
            redis.call("XDEL", stream_key, msg_id)
            deleted = deleted + 1
            break
        end
    end
end
return deleted
'
DELETED_STREAM=$(docker exec cerberus-redis redis-cli EVAL "$PURGE_LUA" 1 "$STREAM_KEY" "$TENANT_ID")
echo "      Removed ${DELETED_STREAM} buffered stream entries for ${TENANT_ID}."
docker exec cerberus-redis redis-cli BGREWRITEAOF >/dev/null

# [3/4] Purge from Dead-Letter Queues (Gateway & Worker JSONL logs)
echo "[3/4] Scrubbing Dead-Letter Queue logs..."
"$PYTHON_BIN" - "$TENANT_ID" <<'PY'
import json
import os
import sys
from pathlib import Path

target_tenant = sys.argv[1]
for dlq_path_str in ("logs/dlq.jsonl", "logs/worker_dlq.jsonl"):
    dlq_path = Path(dlq_path_str)
    if not dlq_path.exists():
        continue
    tmp_path = dlq_path.with_suffix(".jsonl.tmp")
    removed = 0
    kept_lines = []
    with dlq_path.open("r", encoding="utf-8") as src:
        for line in src:
            stripped = line.strip()
            if not stripped:
                continue
            try:
                obj = json.loads(stripped)
            except json.JSONDecodeError:
                kept_lines.append(line)
                continue
            if obj.get("tenant_id") == target_tenant:
                removed += 1
            else:
                kept_lines.append(line if line.endswith("\n") else line + "\n")
    with tmp_path.open("w", encoding="utf-8") as dst:
        dst.writelines(kept_lines)
    os.replace(tmp_path, dlq_path)
    print(f"      Scrubbed {removed} DLQ records from {dlq_path}")
PY

# [4/4] Purge Hive-partitioned Parquet files & DVC cache/remote
echo "[4/4] Deleting Parquet partitions and running DVC push + garbage collection..."
if [ -d "data/snapshots" ]; then
    find data/snapshots -type f -name "tenant=${TENANT_ID}.parquet" -delete
    find data/snapshots -type d -empty -delete
fi

mkdir -p data/snapshots /var/tmp/cerberus_dvc_remote
"$DVC_BIN" add data/snapshots
"$DVC_BIN" push
"$DVC_BIN" gc -w -c -f

echo "=== GDPR Purge Completed: All data for '$TENANT_ID' permanently erased ==="
