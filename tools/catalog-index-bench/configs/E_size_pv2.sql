-- E: files by size + partition values by table and, separately, by file.
CREATE INDEX ON ducklake_data_file (table_id, file_size_bytes);
CREATE INDEX ON ducklake_file_partition_value (table_id);
CREATE INDEX ON ducklake_file_partition_value (data_file_id);
