import asyncio
from collections import defaultdict
from datetime import datetime, timezone
import os
from pathlib import Path
import shutil
import subprocess
import sys
from typing import Any, Dict, List

import asyncpg
import pyarrow as pa
import pyarrow.parquet as pq

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://cerberus_user:cerberus_password@127.0.0.1:5432/cerberus_db",
)
SNAPSHOTS_ROOT = Path("data/snapshots")


async def fetch_hourly_features() -> List[Dict[str, Any]]:
    """Bloc 2: Read ML-ready hourly features (zero PII / no client_ip)."""
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        rows = await conn.fetch(
            """
            SELECT
                tenant_id,
                device_id,
                bucket_hour,
                reading_count,
                temp_mean,
                temp_stddev,
                temp_swing,
                pressure_mean,
                pressure_stddev,
                non_ok_count
            FROM analytics.mart_sensor_hourly_features
            ORDER BY tenant_id, bucket_hour, device_id
            """
        )
        return [dict(row) for row in rows]
    finally:
        await conn.close()


def write_partitioned_parquet(rows: List[Dict[str, Any]], date_str: str) -> List[Path]:
    """Bloc 3: Group rows by tenant_id and write Hive-partitioned Parquet files."""
    grouped: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for row in rows:
        grouped[str(row["tenant_id"])].append(row)

    partition_dir = SNAPSHOTS_ROOT / f"dt={date_str}"
    partition_dir.mkdir(parents=True, exist_ok=True)

    written_files: List[Path] = []
    for tenant_id, tenant_rows in grouped.items():
        table = pa.Table.from_pylist(tenant_rows)
        output_path = partition_dir / f"tenant={tenant_id}.parquet"
        pq.write_table(table, output_path, compression="zstd")
        written_files.append(output_path)
        print(f"[EXPORT] {output_path} ({len(tenant_rows)} rows)")

    return written_files


async def main() -> None:
    rows = await fetch_hourly_features()
    if not rows:
        print("[WARN] analytics.mart_sensor_hourly_features is empty. Run dbt first.")
        return

    today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    write_partitioned_parquet(rows, today_utc)

    # Bloc 4: Track the snapshots directory with DVC and push to remote storage
    Path("/var/tmp/cerberus_dvc_remote").mkdir(parents=True, exist_ok=True)
    dvc_bin = shutil.which("dvc") or str(Path(sys.executable).parent / "dvc")
    subprocess.run([dvc_bin, "add", str(SNAPSHOTS_ROOT)], check=True)
    subprocess.run([dvc_bin, "push"], check=True)
    print("[DVC] Updated data/snapshots.dvc and pushed to /var/tmp/cerberus_dvc_remote successfully.")


if __name__ == "__main__":
    asyncio.run(main())
