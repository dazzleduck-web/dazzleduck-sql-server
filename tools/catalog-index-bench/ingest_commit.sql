-- One ingest commit, as captured: a snapshot, one data file with its column stats and partition values.
\set id random(500000000, 2000000000)
\set tid random(0, 9)
BEGIN;
INSERT INTO ducklake_snapshot VALUES (:id, now(), 4, 1000, 1000) ON CONFLICT DO NOTHING;
INSERT INTO ducklake_data_file VALUES (:id, CASE WHEN :tid = 0 THEN 100 + :id % 20 ELSE 1 END, :id, NULL, NULL, 'main/t1/region=r1/svc=s1/ducklake-' || md5(:id::text) || '.parquet', true, 'parquet', 100000, 4000000, 2000, :id::bigint * 100000, 2, NULL, NULL, NULL) ON CONFLICT DO NOTHING;
INSERT INTO ducklake_file_column_stats SELECT :id, 1, c, 52, 100000, 0, 'a', 'z', NULL, NULL FROM (VALUES (1), (2), (3), (4), (2147483540)) v(c);
INSERT INTO ducklake_file_partition_value VALUES (:id, 1, 0, 'r1'), (:id, 1, 1, 's1');
INSERT INTO ducklake_snapshot_changes VALUES (:id, 'inserted_into_table:1', NULL, NULL, NULL) ON CONFLICT DO NOTHING;
COMMIT;
