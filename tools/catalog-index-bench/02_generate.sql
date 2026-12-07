-- Bulk-fills the catalog DuckLake created (01_create_lake.sql) to a realistic, skewed shape.
-- psql variables (with defaults in run.sh):
--   files          live + retired data files to generate
--   big_pct        percent of files in the one large table (table_id 1)
--   small_tables   number of small tables (table_id 100 ..)
--   snapshots      snapshots to spread the files over
--   retired_pct    percent of data files with end_snapshot set (row-level deletes and updates)
--   delete_pct     percent of data files with a delete file
-- Ids start at 1000, clear of the template rows DuckLake wrote.
\set ON_ERROR_STOP on
SELECT setseed(0.42) \gset

-- Small tables: clones of DuckLake's own 'small' table row, with schema versions and partition info.
INSERT INTO ducklake_table
SELECT 100 + i, gen_random_uuid(), t.begin_snapshot, NULL, t.schema_id, 'small_' || i, 'small_' || i || '/', true
FROM ducklake_table t, generate_series(0, :small_tables - 1) i WHERE t.table_name = 'small';
INSERT INTO ducklake_schema_versions SELECT 1, 1, 100 + i FROM generate_series(0, :small_tables - 1) i;
INSERT INTO ducklake_partition_info SELECT 1000 + i, 100 + i, 6, NULL FROM generate_series(0, :small_tables - 1) i;

-- Snapshots, oldest first, one a minute.
INSERT INTO ducklake_snapshot
SELECT s, now() - make_interval(mins => :snapshots - s), 4, 1000, 1000
FROM generate_series(11, :snapshots) s;

-- Data files, interleaved across tables in id order as continuous ingest writes them. Sizes: 45% in
-- the minor band (5 KB - 8 MB, log-uniform), 35% major (8 - 64 MB), 20% mega (64 - 256 MB).
CREATE TEMP TABLE gen AS
SELECT g AS id,
       CASE WHEN (hashint8(g::bigint) & 2147483647) % 100 < :big_pct THEN 1
            ELSE 100 + (hashint8(g::bigint + 7777) & 2147483647) % :small_tables END AS table_id,
       11 + ((g - 1000)::bigint * (:snapshots - 11) / :files) AS begin_snapshot,
       random() AS r_size, random() AS r_mb, random() AS r_ret
FROM generate_series(1000, 1000 + :files - 1) g;

INSERT INTO ducklake_data_file (data_file_id, table_id, begin_snapshot, end_snapshot, file_order, path,
    path_is_relative, file_format, record_count, file_size_bytes, footer_size, row_id_start, partition_id,
    encryption_key, mapping_id, partial_max)
SELECT id, table_id, begin_snapshot,
       CASE WHEN r_ret * 100 < :retired_pct THEN begin_snapshot + 5 END,
       NULL,
       'main/t' || table_id || '/region=r' || (id % 4) || '/svc=s' || (id % 50) || '/ducklake-' || md5(id::text) || '.parquet',
       true, 'parquet', 100000,
       CASE WHEN r_size < 0.45 THEN (exp(ln(5000) + r_mb * (ln(8388607) - ln(5000))))::bigint
            WHEN r_size < 0.80 THEN 8388608 + (r_mb * (67108864 - 8388608))::bigint
            ELSE 67108864 + (r_mb * (268435456 - 67108864))::bigint END,
       2000, id::bigint * 100000,
       CASE WHEN table_id = 1 THEN 2 ELSE 900 + table_id END,
       NULL, NULL, NULL
FROM gen;

-- Two partition values per file: region (4 values) and svc (50 values in the large table, 5 in small).
INSERT INTO ducklake_file_partition_value
SELECT id, table_id, 0, 'r' || (id % 4) FROM gen
UNION ALL
SELECT id, table_id, 1, 's' || (id % CASE WHEN table_id = 1 THEN 50 ELSE 5 END) FROM gen;

-- Five column-stats rows per file, as DuckLake writes for a four-column table (plus the row id).
INSERT INTO ducklake_file_column_stats
SELECT g.id, g.table_id, c.column_id, 52, 100000, 0, 'a', 'z', NULL, NULL
FROM gen g CROSS JOIN (VALUES (1), (2), (3), (4), (2147483540)) c(column_id);

-- Delete files.
INSERT INTO ducklake_delete_file
SELECT 10000000 + id, table_id, begin_snapshot + 2, NULL, id,
       'main/t' || table_id || '/ducklake-' || md5(id::text) || '-delete.parquet', true, 'parquet', 10, 4000, 500, NULL, NULL
FROM gen WHERE (id::bigint * 104729) % 100 < :delete_pct;

DROP TABLE gen;
VACUUM ANALYZE;
