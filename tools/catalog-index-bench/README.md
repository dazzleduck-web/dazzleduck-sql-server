# catalog-index-bench

Measures what candidate indexes on a Postgres-backed DuckLake catalog do to compaction's reads, the
query path's file listing, and the write path (ingest and merge commits). It backs the compaction
section of `doc/DUCKLAKE_CATALOG_TUNING.md`.

## What is real and what is synthetic

- **Schema:** real. The patched DuckLake (the `ducklake.patch.release` in the root `pom.xml`, on
  DuckDB v1.5.6) creates the catalog and two partitioned tables (`01_create_lake.sql`).
- **Statements:** real. Every read in `reads.sql` is the inner `SELECT` of a `COPY (...) TO STDOUT`
  that DuckLake sent during a `ducklake_merge_adjacent_files` call or a table scan, captured with
  `log_statement = all`. The write scripts reproduce the captured ingest and merge commits.
  The discovery queries (`discovery_*.sql`) are rendered from
  `DuckDbTierCompactor.discoverySqlPostgres` for the minor, major and mega tiers.
- **Data:** synthetic, from `02_generate.sql`: one large table holding most files, a set of small
  tables, two partition keys per file, sizes across the three tier bands, some retired rows and
  delete files. A churn phase of merge and ingest commits, then `VACUUM ANALYZE`, gives the heap the
  holes a compacted catalog has — an insert-only fixture is what made the old BRIN recommendation
  wrong.

## Running it

```bash
# 1. Postgres 18 in Docker, catalog created by the patched DuckLake
DUCKDB=/path/to/duckdb DUCKLAKE_EXT=/path/to/ducklake.duckdb_extension ./setup.sh

# 2. Generate, churn, and measure every configuration in configs/
export PGPASSWORD=bench PGHOST=127.0.0.1 PGPORT=56543 PGUSER=postgres
python3 run.py                         # 1M files, about 10 minutes
python3 run.py --files 20000 --churn-merges 50 --write-seconds 5 --reps 2   # smoke test
python3 run.py --skip-generate --configs A,D                                 # reuse `base`
```

Results land in `results/` as `results.md` and `results.json`. `results/baseline-1m-pg18/` is the
run the tuning doc quotes (1M files, Postgres 18.4); other runs are git-ignored.

## How a configuration is measured

`configs/base_spec.sql` (the four indexes the tuning doc already recommends) is built into the
`base` database before churn. Each other file in `configs/` adds indexes on a fresh
`CREATE DATABASE ... TEMPLATE base` clone, so every configuration starts from identical data. Then:

- **Reads:** each statement runs as `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)`, two warm-ups then the
  median of `--reps`, for the large table and a small one, and for the minor and mega bands.
- **Writes:** `pgbench`, `--clients` clients for `--write-seconds`, three ingest commits to one
  merge commit. WAL per transaction comes from the LSN difference.

## Limits

- Absolute times are from Docker on a laptop. Compare configurations with each other, not with RDS.
- The data distribution is a guess at production's. Check skew, retired-row share and delete-file
  share on the real catalog before generalising.
- Reads are timed inside Postgres; the transfer of rows to DuckDB is the same for every
  configuration and is not included.
