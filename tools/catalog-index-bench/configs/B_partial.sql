-- B: live files by size (partial, as first drafted) + partition values by table.
CREATE INDEX ON ducklake_data_file (table_id, file_size_bytes) WHERE end_snapshot IS NULL;
CREATE INDEX ON ducklake_file_partition_value (table_id);
