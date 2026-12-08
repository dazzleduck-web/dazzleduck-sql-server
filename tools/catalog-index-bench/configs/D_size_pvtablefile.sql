-- D: files by size + partition values by (table, file): one index; skip scan serves the deletes on PG 18.
CREATE INDEX ON ducklake_data_file (table_id, file_size_bytes);
CREATE INDEX ON ducklake_file_partition_value (table_id, data_file_id);
