-- Rendered from DuckDbTierCompactor.discoverySqlPostgres (main minor tier).
WITH live_tables AS (
  SELECT t.table_id, t.table_name, s.schema_id, s.schema_name
  FROM "public".ducklake_table t
  JOIN "public".ducklake_schema s ON s.schema_id = t.schema_id AND s.end_snapshot IS NULL
  WHERE t.end_snapshot IS NULL
),
options AS (
  SELECT scope, scope_id, max(value) AS value
  FROM "public".ducklake_metadata WHERE key = 'auto_compact'
  GROUP BY scope, scope_id
),
compactable AS (
  SELECT lt.* FROM live_tables lt
  LEFT JOIN options ot ON ot.scope = 'table' AND ot.scope_id = lt.table_id
  LEFT JOIN options os ON os.scope = 'schema' AND os.scope_id = lt.schema_id
  LEFT JOIN options oc ON oc.scope IS NULL
  WHERE coalesce(ot.value, os.value, oc.value, 'true') = 'true'
),
files AS (
  SELECT d.data_file_id, d.table_id, d.partition_id, d.file_size_bytes, d.begin_snapshot
  FROM "public".ducklake_data_file d
  JOIN compactable c ON c.table_id = d.table_id
  WHERE d.end_snapshot IS NULL AND d.file_size_bytes >= 0 AND d.file_size_bytes < 8388608
    AND NOT EXISTS (
      SELECT 1 FROM "public".ducklake_delete_file x WHERE x.data_file_id = d.data_file_id)
),
versions AS (
  SELECT table_id, begin_snapshot, schema_version,
         lead(begin_snapshot, 1, 9223372036854775807)
           OVER (PARTITION BY table_id ORDER BY begin_snapshot) AS next_begin
  FROM "public".ducklake_schema_versions
),
partition_keys AS (
  SELECT pv.data_file_id,
         string_agg(coalesce(pv.partition_value, chr(1)), chr(31) ORDER BY pv.partition_key_index) AS pkey
  FROM "public".ducklake_file_partition_value pv
  JOIN files f ON f.data_file_id = pv.data_file_id
  GROUP BY pv.data_file_id
),
oldest AS (
  SELECT min(snapshot_time) AS snapshot_time FROM "public".ducklake_snapshot
),
eligible AS (
  SELECT f.table_id, f.partition_id, f.file_size_bytes, v.schema_version,
         coalesce(k.pkey, '') AS pkey,
         coalesce(sn.snapshot_time, oldest.snapshot_time) AS committed
  FROM files f
  LEFT JOIN "public".ducklake_snapshot sn ON sn.snapshot_id = f.begin_snapshot
  CROSS JOIN oldest
  LEFT JOIN versions v ON v.table_id = f.table_id
       AND f.begin_snapshot >= v.begin_snapshot AND f.begin_snapshot < v.next_begin
  LEFT JOIN partition_keys k ON k.data_file_id = f.data_file_id
),
groups AS (
  SELECT table_id, count(*) AS files, sum(file_size_bytes) AS bytes,
         (array_agg(committed ORDER BY committed))[2] AS second_oldest,
         count(*) FILTER (WHERE committed >= now() - make_interval(secs => 600)) AS recent
  FROM eligible
  GROUP BY table_id, schema_version, partition_id, pkey
  HAVING count(*) >= 2
),
sorted_tables AS (
  SELECT DISTINCT table_id FROM "public".ducklake_sort_info WHERE end_snapshot IS NULL
)
SELECT c.schema_name::text AS schema_name, c.table_name::text AS table_name,
       sum(g.files)::bigint AS files_waiting,
       sum(g.bytes)::bigint AS bytes_waiting,
       (extract(epoch FROM min(g.second_oldest)) * 1000)::bigint AS oldest_waiting_ms,
       (count(*) FILTER (WHERE g.recent > 0))::integer AS busy_partitions,
       bool_or(st.table_id IS NOT NULL) AS sorted
FROM groups g
JOIN compactable c USING (table_id)
LEFT JOIN sorted_tables st USING (table_id)
GROUP BY c.schema_name, c.table_name, c.table_id
HAVING bool_or(g.files >= 4 OR g.second_oldest <= now() - make_interval(secs => 300));
