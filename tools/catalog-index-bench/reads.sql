-- Read statements, captured with log_statement = all from DuckDB v1.5.6 + DuckLake v1.5.6-dazzleduck.5
-- (the inner SELECT of each COPY (...) TO STDOUT the Postgres scanner sends). One per line:
--   name|SQL with :tid (table), :mn / :mx (tier band), :snap (snapshot)
merge.candidates|SELECT "begin_snapshot", "data_file_id", "table_id", "end_snapshot", "file_size_bytes", "partition_id", "row_id_start" FROM "public"."ducklake_data_file" WHERE "table_id" = ':tid' AND ("file_size_bytes" >= ':mn' AND "file_size_bytes" < ':mx')
merge.partition_values_by_table|SELECT "table_id", "data_file_id", "partition_value", "partition_key_index" FROM "public"."ducklake_file_partition_value" WHERE "table_id" = ':tid'
merge.delete_files|SELECT "table_id", "end_snapshot", "data_file_id" FROM "public"."ducklake_delete_file" WHERE "table_id" = ':tid'
merge.file_list|SELECT "data_file_id", "begin_snapshot", "table_id", "end_snapshot", "file_size_bytes", "record_count", "row_id_start", "mapping_id", "partial_max", "partition_id", "path", "path_is_relative", "footer_size" FROM "public"."ducklake_data_file" WHERE "table_id" = ':tid' AND ("file_size_bytes" >= ':mn' AND "file_size_bytes" < ':mx')
merge.partition_values_all|SELECT "data_file_id", "partition_value", "partition_key_index" FROM "public"."ducklake_file_partition_value"
merge.delete_file_list|SELECT "table_id", "delete_file_id", "begin_snapshot", "end_snapshot", "data_file_id", "path", "path_is_relative", "format", "delete_count", "file_size_bytes", "footer_size", "partial_max" FROM "public"."ducklake_delete_file" WHERE "table_id" = ':tid'
query.file_list|SELECT "data_file_id", "table_id", "begin_snapshot", "end_snapshot", "path", "path_is_relative", "file_size_bytes", "footer_size", "row_id_start", "partial_max", "mapping_id" FROM "public"."ducklake_data_file" WHERE "table_id" = ':tid' AND "begin_snapshot" <= ':snap'
