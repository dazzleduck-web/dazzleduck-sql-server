-- Built into the base database before churn, so every configuration has them: the four indexes
-- DUCKLAKE_CATALOG_TUNING.md recommends today.
CREATE INDEX ON ducklake_data_file (table_id, begin_snapshot);
CREATE INDEX ON ducklake_delete_file (table_id, begin_snapshot);
CREATE INDEX ON ducklake_file_column_stats (table_id, column_id);
CREATE INDEX ON ducklake_file_column_stats (data_file_id);
