#!/usr/bin/env bash
# Starts a Postgres 18 container and has the patched DuckLake create the catalog in database `catalog`.
#
#   DUCKDB=/path/to/duckdb-v1.5.6 DUCKLAKE_EXT=/path/to/ducklake.duckdb_extension ./setup.sh
#
# DuckDB v1.5.6: https://github.com/duckdb/duckdb/releases/tag/v1.5.6 (duckdb_cli-<platform>.zip)
# Extension: https://github.com/dazzleduck-web/ducklake/releases (the ducklake.patch.release in the
# root pom.xml), saved as ducklake.duckdb_extension — DuckDB derives the entry point from the file name.
set -euo pipefail
cd "$(dirname "$0")"

: "${DUCKDB:?set DUCKDB to a DuckDB v1.5.6 CLI}"
: "${DUCKLAKE_EXT:?set DUCKLAKE_EXT to the patched ducklake.duckdb_extension}"
PORT="${PGPORT:-56543}"
IMAGE="${PG_IMAGE:-postgres:18}"
DATA_PATH="${DATA_PATH:-$(mktemp -d)/}"

docker rm -f ddbench-pg >/dev/null 2>&1 || true
docker run -d --name ddbench-pg -p "127.0.0.1:${PORT}:5432" -e POSTGRES_PASSWORD=bench -e POSTGRES_DB=catalog \
  --shm-size=1g "$IMAGE" -c shared_preload_libraries=pg_stat_statements -c shared_buffers=1GB \
  -c track_io_timing=on -c max_wal_size=4GB -c work_mem=64MB -c maintenance_work_mem=512MB >/dev/null
until docker exec ddbench-pg pg_isready -U postgres -d catalog >/dev/null 2>&1; do sleep 1; done
sleep 2

export PGPASSWORD=bench PGHOST=127.0.0.1 PGPORT="$PORT" PGUSER=postgres
psql -X -q -d catalog -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"

sed -e "s|ducklake_ext|${DUCKLAKE_EXT}|" \
    -e "s|pgconn|host=127.0.0.1 port=${PORT} dbname=catalog user=postgres password=bench|" \
    -e "s|datapath|${DATA_PATH}|" 01_create_lake.sql > "${DATA_PATH%/}/create_lake.sql"
"$DUCKDB" -unsigned -c ".read ${DATA_PATH%/}/create_lake.sql" >/dev/null
echo "catalog ready on 127.0.0.1:${PORT}; now: PGPASSWORD=bench PGHOST=127.0.0.1 PGPORT=${PORT} PGUSER=postgres python3 run.py"
