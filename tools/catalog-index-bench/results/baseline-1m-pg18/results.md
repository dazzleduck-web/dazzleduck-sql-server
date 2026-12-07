# Catalog index benchmark — 1,000,000 files, 90% in one table, 20 small tables

Postgres: `18.4 (Debian 18.4-1.pgdg13+1)`. Reads: median of 5 `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)` runs, warm cache. Writes: pgbench, 4 clients, 30s, 3 ingest : 1 merge commit.

- **A_spec** — A: the spec indexes only (in base); nothing added.
- **B_partial** — B: live files by size (partial, as first drafted) + partition values by table.
- **C_size_pvtable** — C: files by size (not partial) + partition values by table.
- **D_size_pvtablefile** — D: files by size + partition values by (table, file): one index; skip scan serves the deletes on PG 18.
- **E_size_pv2** — E: files by size + partition values by table and, separately, by file.

## Reads (ms, median)

| statement | case | rows | A | B | C | D | E |
|---|---|---|---|---|---|---|---|
| `merge.candidates` | big/minor | 400664 | 126.23 | 83.65 | 104.08 | 95.69 | 59.4 |
| `merge.file_list` | big/minor | 400664 | 99.01 | 81.31 | 82.0 | 93.86 | 75.24 |
| `merge.candidates` | big/mega | 176043 | 60.94 | 72.54 | 47.35 | 75.4 | 59.56 |
| `merge.file_list` | big/mega | 176043 | 77.02 | 79.98 | 58.06 | 59.98 | 48.96 |
| `merge.partition_values_by_table` | big | 1773306 | 110.64 | 177.72 | 166.43 | 155.95 | 117.98 |
| `merge.delete_files` | big | 8751 | 0.6 | 0.88 | 0.91 | 0.87 | 0.61 |
| `merge.delete_file_list` | big | 8751 | 0.76 | 0.85 | 1.15 | 1.0 | 0.74 |
| `query.file_list` | big | 878653 | 109.61 | 98.43 | 85.42 | 134.35 | 79.96 |
| `merge.candidates` | small/minor | 2237 | 11.02 | 9.24 | 4.77 | 5.81 | 4.35 |
| `merge.file_list` | small/minor | 2237 | 11.14 | 7.71 | 5.49 | 7.35 | 4.11 |
| `merge.candidates` | small/mega | 1012 | 11.18 | 6.69 | 2.32 | 4.19 | 2.59 |
| `merge.file_list` | small/mega | 1012 | 10.89 | 6.98 | 2.44 | 4.11 | 2.55 |
| `merge.partition_values_by_table` | small | 9868 | 43.21 | 8.21 | 8.0 | 17.66 | 7.45 |
| `merge.delete_files` | small | 47 | 0.17 | 0.11 | 0.1 | 0.17 | 0.09 |
| `merge.delete_file_list` | small | 47 | 0.19 | 0.12 | 0.1 | 0.18 | 0.12 |
| `query.file_list` | small | 4934 | 8.78 | 7.24 | 6.39 | 10.78 | 7.24 |
| `merge.partition_values_all` | all | 1969464 | 94.18 | 103.49 | 87.44 | 138.12 | 92.33 |
| `discovery` | minor | 21 | 2042.35 | 2143.4 | 1508.85 | 2259.72 | 1875.4 |
| `discovery` | major | 21 | 1544.31 | 1396.25 | 821.57 | 1442.1 | 1370.09 |
| `discovery` | mega | 21 | 1037.4 | 861.12 | 909.85 | 950.92 | 958.09 |

## Plans (scans of the file tables)

| statement | case | A | B | C | D | E |
|---|---|---|---|---|---|---|
| `merge.candidates` | big/minor | data_file:Seq | data_file:Seq | data_file:Seq | data_file:Seq | data_file:Seq |
| `merge.file_list` | big/minor | data_file:Seq | data_file:Seq | data_file:Seq | data_file:Seq | data_file:Seq |
| `merge.candidates` | big/mega | data_file:Seq | data_file:Seq | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx) | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx) | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx) |
| `merge.file_list` | big/mega | data_file:Seq | data_file:Seq | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx) | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx) | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx) |
| `merge.partition_values_by_table` | big | file_partition_value:Seq | file_partition_value:Seq | file_partition_value:Seq | file_partition_value:Seq | file_partition_value:Seq |
| `merge.delete_files` | big | delete_file:Seq | delete_file:Seq | delete_file:Seq | delete_file:Seq | delete_file:Seq |
| `merge.delete_file_list` | big | delete_file:Seq | delete_file:Seq | delete_file:Seq | delete_file:Seq | delete_file:Seq |
| `query.file_list` | big | data_file:Seq | data_file:Seq | data_file:Seq | data_file:Seq | data_file:Seq |
| `merge.candidates` | small/minor | data_file:Index(ducklake_data_file_table_id_begin_snapshot_idx) | data_file:Index(ducklake_data_file_table_id_begin_snapshot_idx) | data_file:Index(ducklake_data_file_table_id_file_size_bytes_idx) | data_file:Index(ducklake_data_file_table_id_file_size_bytes_idx) | data_file:Index(ducklake_data_file_table_id_file_size_bytes_idx) |
| `merge.file_list` | small/minor | data_file:Index(ducklake_data_file_table_id_begin_snapshot_idx) | data_file:Index(ducklake_data_file_table_id_begin_snapshot_idx) | data_file:Index(ducklake_data_file_table_id_file_size_bytes_idx) | data_file:Index(ducklake_data_file_table_id_file_size_bytes_idx) | data_file:Index(ducklake_data_file_table_id_file_size_bytes_idx) |
| `merge.candidates` | small/mega | data_file:Index(ducklake_data_file_table_id_begin_snapshot_idx) | data_file:Index(ducklake_data_file_table_id_begin_snapshot_idx) | data_file:Index(ducklake_data_file_table_id_file_size_bytes_idx) | data_file:Index(ducklake_data_file_table_id_file_size_bytes_idx) | data_file:Index(ducklake_data_file_table_id_file_size_bytes_idx) |
| `merge.file_list` | small/mega | data_file:Index(ducklake_data_file_table_id_begin_snapshot_idx) | data_file:Index(ducklake_data_file_table_id_begin_snapshot_idx) | data_file:Index(ducklake_data_file_table_id_file_size_bytes_idx) | data_file:Index(ducklake_data_file_table_id_file_size_bytes_idx) | data_file:Index(ducklake_data_file_table_id_file_size_bytes_idx) |
| `merge.partition_values_by_table` | small | file_partition_value:Seq | file_partition_value:Index(ducklake_file_partition_value_table_id_idx) | file_partition_value:Index(ducklake_file_partition_value_table_id_idx) | file_partition_value:Bitmap(ducklake_file_partition_value_table_id_data_file_id_idx) | file_partition_value:Index(ducklake_file_partition_value_table_id_idx) |
| `merge.delete_files` | small | delete_file:Index(ducklake_delete_file_table_id_begin_snapshot_idx) | delete_file:Index(ducklake_delete_file_table_id_begin_snapshot_idx) | delete_file:Index(ducklake_delete_file_table_id_begin_snapshot_idx) | delete_file:Index(ducklake_delete_file_table_id_begin_snapshot_idx) | delete_file:Index(ducklake_delete_file_table_id_begin_snapshot_idx) |
| `merge.delete_file_list` | small | delete_file:Index(ducklake_delete_file_table_id_begin_snapshot_idx) | delete_file:Index(ducklake_delete_file_table_id_begin_snapshot_idx) | delete_file:Index(ducklake_delete_file_table_id_begin_snapshot_idx) | delete_file:Index(ducklake_delete_file_table_id_begin_snapshot_idx) | delete_file:Index(ducklake_delete_file_table_id_begin_snapshot_idx) |
| `query.file_list` | small | data_file:Index(ducklake_data_file_table_id_begin_snapshot_idx) | data_file:Index(ducklake_data_file_table_id_begin_snapshot_idx) | data_file:Index(ducklake_data_file_table_id_begin_snapshot_idx) | data_file:Index(ducklake_data_file_table_id_begin_snapshot_idx) | data_file:Index(ducklake_data_file_table_id_begin_snapshot_idx) |
| `merge.partition_values_all` | all | file_partition_value:Seq | file_partition_value:Seq | file_partition_value:Seq | file_partition_value:Seq | file_partition_value:Seq |
| `discovery` | minor | data_file:Bitmap(ducklake_data_file_table_id_begin_snapshot_idx); delete_file:Seq; file_partition_value:Seq | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx); delete_file:Seq; file_partition_value:Seq | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx); delete_file:Seq; file_partition_value:Seq | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx); delete_file:Seq; file_partition_value:Seq | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx); delete_file:Seq; file_partition_value:Seq |
| `discovery` | major | data_file:Bitmap(ducklake_data_file_table_id_begin_snapshot_idx); delete_file:Seq; file_partition_value:Seq | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx); delete_file:Seq; file_partition_value:Seq | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx); delete_file:Seq; file_partition_value:Seq | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx); delete_file:Seq; file_partition_value:Seq | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx); delete_file:Seq; file_partition_value:Seq |
| `discovery` | mega | data_file:Bitmap(ducklake_data_file_table_id_begin_snapshot_idx); delete_file:Seq; file_partition_value:Seq | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx); delete_file:Seq; file_partition_value:Seq | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx); delete_file:Seq; file_partition_value:Seq | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx); delete_file:Seq; file_partition_value:Seq | data_file:Bitmap(ducklake_data_file_table_id_file_size_bytes_idx); delete_file:Seq; file_partition_value:Seq |

## Writes

| config | total tps | ingest ms | merge ms | WAL bytes/txn | extra index MB |
|---|---|---|---|---|---|
| A_spec | 88 | 5.55 | 163.13 | 18,656 | 0.0 |
| B_partial | 97 | 4.95 | 149.47 | 18,912 | 39.6 |
| C_size_pvtable | 77 | 6.98 | 184.68 | 19,436 | 40.4 |
| D_size_pvtablefile | 687 | 4.57 | 9.54 | 16,080 | 74.0 |
| E_size_pv2 | 626 | 4.98 | 10.57 | 16,714 | 78.5 |

## Index sizes (bytes)

- A_spec: `ducklake_data_file_pkey` 21.7 MB, `ducklake_data_file_table_id_begin_snapshot_idx` 9.6 MB, `ducklake_delete_file_pkey` 0.2 MB, `ducklake_delete_file_table_id_begin_snapshot_idx` 0.3 MB, `ducklake_file_column_stats_data_file_id_idx` 56.2 MB, `ducklake_file_column_stats_table_id_column_id_idx` 34.0 MB
- B_partial: `ducklake_data_file_pkey` 21.7 MB, `ducklake_data_file_table_id_begin_snapshot_idx` 9.6 MB, `ducklake_data_file_table_id_file_size_bytes_idx` 26.6 MB, `ducklake_delete_file_pkey` 0.2 MB, `ducklake_delete_file_table_id_begin_snapshot_idx` 0.3 MB, `ducklake_file_column_stats_data_file_id_idx` 56.2 MB, `ducklake_file_column_stats_table_id_column_id_idx` 34.0 MB, `ducklake_file_partition_value_table_id_idx` 13.0 MB
- C_size_pvtable: `ducklake_data_file_pkey` 21.7 MB, `ducklake_data_file_table_id_begin_snapshot_idx` 9.6 MB, `ducklake_data_file_table_id_file_size_bytes_idx` 27.4 MB, `ducklake_delete_file_pkey` 0.2 MB, `ducklake_delete_file_table_id_begin_snapshot_idx` 0.3 MB, `ducklake_file_column_stats_data_file_id_idx` 56.2 MB, `ducklake_file_column_stats_table_id_column_id_idx` 34.0 MB, `ducklake_file_partition_value_table_id_idx` 13.0 MB
- D_size_pvtablefile: `ducklake_data_file_pkey` 21.7 MB, `ducklake_data_file_table_id_begin_snapshot_idx` 9.6 MB, `ducklake_data_file_table_id_file_size_bytes_idx` 27.4 MB, `ducklake_delete_file_pkey` 0.2 MB, `ducklake_delete_file_table_id_begin_snapshot_idx` 0.3 MB, `ducklake_file_column_stats_data_file_id_idx` 56.2 MB, `ducklake_file_column_stats_table_id_column_id_idx` 34.0 MB, `ducklake_file_partition_value_table_id_data_file_id_idx` 46.6 MB
- E_size_pv2: `ducklake_data_file_pkey` 21.7 MB, `ducklake_data_file_table_id_begin_snapshot_idx` 9.6 MB, `ducklake_data_file_table_id_file_size_bytes_idx` 27.4 MB, `ducklake_delete_file_pkey` 0.2 MB, `ducklake_delete_file_table_id_begin_snapshot_idx` 0.3 MB, `ducklake_file_column_stats_data_file_id_idx` 56.2 MB, `ducklake_file_column_stats_table_id_column_id_idx` 34.0 MB, `ducklake_file_partition_value_data_file_id_idx` 38.1 MB, `ducklake_file_partition_value_table_id_idx` 13.0 MB
