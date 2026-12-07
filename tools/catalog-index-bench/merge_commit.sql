-- One merge commit, as captured: 12 source files deleted by id from every file table, one output inserted.
\set id random(500000000, 2000000000)
\set f random(1000, 1000 + :files - 13)
BEGIN;
INSERT INTO ducklake_snapshot VALUES (:id, now(), 4, 1000, 1000) ON CONFLICT DO NOTHING;
DELETE FROM ducklake_data_file WHERE data_file_id IN (:f, :f+1, :f+2, :f+3, :f+4, :f+5, :f+6, :f+7, :f+8, :f+9, :f+10, :f+11);
DELETE FROM ducklake_file_column_stats WHERE data_file_id IN (:f, :f+1, :f+2, :f+3, :f+4, :f+5, :f+6, :f+7, :f+8, :f+9, :f+10, :f+11);
DELETE FROM ducklake_delete_file WHERE data_file_id IN (:f, :f+1, :f+2, :f+3, :f+4, :f+5, :f+6, :f+7, :f+8, :f+9, :f+10, :f+11);
DELETE FROM ducklake_file_partition_value WHERE data_file_id IN (:f, :f+1, :f+2, :f+3, :f+4, :f+5, :f+6, :f+7, :f+8, :f+9, :f+10, :f+11);
DELETE FROM ducklake_file_variant_stats WHERE data_file_id IN (:f, :f+1, :f+2, :f+3, :f+4, :f+5, :f+6, :f+7, :f+8, :f+9, :f+10, :f+11);
INSERT INTO ducklake_files_scheduled_for_deletion SELECT :f + i, 'main/t1/ducklake-' || md5((:f + i)::text) || '.parquet', true, now() FROM generate_series(0, 11) i;
INSERT INTO ducklake_data_file VALUES (:id, 1, :id, NULL, NULL, 'main/t1/region=r1/svc=s1/ducklake-' || md5(:id::text) || '.parquet', true, 'parquet', 1200000, 48000000, 2000, :id::bigint * 100000, 2, NULL, NULL, NULL) ON CONFLICT DO NOTHING;
INSERT INTO ducklake_file_column_stats SELECT :id, 1, c, 52, 1200000, 0, 'a', 'z', NULL, NULL FROM (VALUES (1), (2), (3), (4), (2147483540)) v(c);
INSERT INTO ducklake_file_partition_value VALUES (:id, 1, 0, 'r1'), (:id, 1, 1, 's1');
INSERT INTO ducklake_snapshot_changes VALUES (:id, 'merge_adjacent:1', NULL, NULL, NULL) ON CONFLICT DO NOTHING;
COMMIT;
