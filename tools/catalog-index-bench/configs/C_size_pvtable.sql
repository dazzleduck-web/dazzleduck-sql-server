-- C: files by size (not partial) + partition values by table.
CREATE INDEX ON ducklake_data_file (table_id, file_size_bytes);
CREATE INDEX ON ducklake_file_partition_value (table_id);
