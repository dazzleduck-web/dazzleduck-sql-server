-- Run with DuckDB v1.5.6 (-unsigned) and the patched DuckLake extension: creates the catalog with
-- DuckLake's own DDL plus real tables, whose rows the generator clones in bulk.
-- setup.sh substitutes ducklake_ext, pgconn and datapath below.
LOAD 'ducklake_ext';
ATTACH 'ducklake:postgres:pgconn' AS lake (DATA_PATH 'datapath', DATA_INLINING_ROW_LIMIT 0);
USE lake;
CREATE TABLE big (region VARCHAR, svc VARCHAR, v BIGINT, msg VARCHAR);
ALTER TABLE big SET PARTITIONED BY (region, svc);
INSERT INTO big SELECT 'r' || (i % 2), 's' || (i % 3), i, 'm' || i FROM range(600) t(i);
INSERT INTO big SELECT 'r' || (i % 2), 's' || (i % 3), i, 'm' || i FROM range(600) t(i);
CREATE TABLE small (region VARCHAR, svc VARCHAR, v BIGINT, msg VARCHAR);
ALTER TABLE small SET PARTITIONED BY (region, svc);
INSERT INTO small SELECT 'r' || (i % 2), 's' || (i % 3), i, 'm' || i FROM range(600) t(i);
INSERT INTO small SELECT 'r' || (i % 2), 's' || (i % 3), i, 'm' || i FROM range(600) t(i);
