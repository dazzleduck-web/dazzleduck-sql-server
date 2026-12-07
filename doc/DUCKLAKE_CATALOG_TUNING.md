# Tuning a Postgres-backed DuckLake Catalog

DuckLake keeps its metadata in a SQL database. When that database is Postgres, the catalog becomes
an OLTP workload sitting underneath an analytical one, and it arrives with **no indexes and no
foreign keys at all** — only five primary keys across twenty-nine tables. This note records which
indexes are worth adding, why partitioning is the wrong tool here, and what changes if you use a
DuckDB file as the catalog instead.

Everything below was measured rather than reasoned about. See [Method](#method) for the setup and
its limits before trusting a specific number — and note that one recommendation has since been
corrected by production, which is called out where it applies.

## What to do

```sql
CREATE INDEX CONCURRENTLY ON ducklake_data_file          (table_id, begin_snapshot);
CREATE INDEX CONCURRENTLY ON ducklake_delete_file        (table_id, begin_snapshot);
CREATE INDEX CONCURRENTLY ON ducklake_file_column_stats  (table_id, column_id);
CREATE INDEX CONCURRENTLY ON ducklake_file_column_stats  (data_file_id);

-- For compaction (ducklake_merge_adjacent_files and the compactor's discovery query):
CREATE INDEX CONCURRENTLY ducklake_file_partition_value_table_file
  ON ducklake_file_partition_value (table_id, data_file_id);    -- Postgres 18; see below for 17
CREATE INDEX CONCURRENTLY ducklake_data_file_table_size
  ON ducklake_data_file (table_id, file_size_bytes);
```

All six are zero-downtime, need no schema migration, and leave every primary key untouched. The last
two are additions, not replacements: none of the first four can be modified to serve compaction —
see [Why the existing indexes stay as they are](#why-the-existing-indexes-stay-as-they-are). The
partition-value index matters most: on a million-file catalog it made merge commits 17x faster. Do
not partition these tables — see [Why not partitioning](#why-not-partitioning).

> **Changed from an earlier revision.** The fourth index was `USING brin (data_file_id)`, on the
> strength of a measured heap correlation of 0.9999642 — measured on an insert-only table, with no
> compaction running. **It did not hold in production**: once compaction deletes stats rows and new
> ids are written into the freed space, the planner stops using the BRIN index and runs a sequential
> scan, so the compaction delete gets no benefit at all. It is now a plain btree. See
> [Why a btree on `data_file_id`](#why-a-btree-on-data_file_id).

A btree needs no summarisation, so the compaction service no longer has anything to run before
`ducklake_merge_adjacent_files`.

## What the catalog actually looks like

A freshly created Postgres-backed catalog:

```
PRIMARY KEYS:  ducklake_data_file(data_file_id), ducklake_delete_file(delete_file_id),
               ducklake_schema(schema_id), ducklake_snapshot(snapshot_id),
               ducklake_snapshot_changes(snapshot_id)
FOREIGN KEYS:  none
OTHER INDEXES: none
```

Seventeen of the twenty-nine tables carry `table_id`, and none of them has an index on it. Every
per-table metadata lookup is therefore a sequential scan until you add one.

## How DuckLake queries the catalog

Captured with `log_statement = all`. DuckLake reads through the Postgres scanner, so every read
arrives as `COPY (SELECT ...) TO STDOUT (FORMAT binary)` against a single table — it never pushes a
join into Postgres.

Only some reads carry a `table_id` predicate:

| Table | Predicate | Prunable by `table_id` |
|---|---|---|
| `ducklake_data_file` | `table_id = ? AND begin_snapshot <= ?` | yes |
| `ducklake_data_file` | `begin_snapshot <= ?` (attach-time), and bare, no `WHERE` (housekeeping) | no |
| `ducklake_delete_file` | `table_id = ? AND begin_snapshot <= ?` | yes |
| `ducklake_table_stats`, `ducklake_table_column_stats`, `ducklake_schema_versions` | `table_id = ?` | yes |
| `ducklake_file_column_stats` | `column_id = ? AND table_id = ?` | yes |
| `ducklake_file_column_stats` | `data_file_id IN (...)` (DELETE, from compaction) | **no** |
| `ducklake_data_file` | `table_id = ? AND file_size_bytes >= ? AND file_size_bytes < ?`, twice per `merge_adjacent_files` call (DuckLake's `end_snapshot IS NULL` is applied in DuckDB, not sent) | yes |
| `ducklake_file_partition_value` | `table_id = ?`, once per `merge_adjacent_files` call | yes |
| `ducklake_file_partition_value` | up to `v1.5.6-dazzleduck.5`: none — the whole table, once per `merge_adjacent_files` call; from `.6`: `table_id = ?` | `.6`: yes |
| `ducklake_file_partition_value` | `data_file_id IN (...)` (DELETE, from every merge commit and snapshot expiry) | **no** |
| `ducklake_column`, `ducklake_column_tag`, `ducklake_partition_info`, `ducklake_partition_column`, `ducklake_sort_info`, `ducklake_sort_expression`, `ducklake_table` | none | no |

Two consequences worth internalising:

- `ducklake_column` is read **whole**, with no `table_id` filter, to build the schema cache on
  attach. Anything that makes a full read of it more expensive makes every attach slower.
- Stats are fetched **one statement per referenced column**. Measured on a 60-column table:

  ```
  filter on  1 column(s):  48 statements to postgres,  1 touching file_column_stats
  filter on 10 column(s):  57 statements to postgres, 10 touching file_column_stats
  filter on 30 column(s):  77 statements to postgres, 30 touching file_column_stats
  ```

  A fixed base of roughly 47 statements plus one per filtered column, each a round trip. On wide
  tables, **narrowing projections and filters reduces catalog traffic linearly** — the cheapest
  lever available, and it costs nothing to apply.

## `ducklake_file_column_stats` — the index that matters most

This is the largest and write-hottest table in the catalog: one row per file **per column**, so a
50-column table writes 50+ catalog rows per Parquet file. Benchmarked at 3.6M rows (60k files x 60
columns, 375 MB heap, 20 tables):

| Index | Read query | Plan | Buffers |
|---|---|---|---|
| none | 38.40 ms | Parallel Seq Scan | 47,998 |
| `(table_id)` | 8.71 ms | Index Scan | 2,559 |
| `(column_id)` | 33.02 ms | Bitmap Heap Scan | 48,054 |
| **`(table_id, column_id)`** | **1.05 ms** | Index Scan | 2,408 |
| `(table_id, column_id) INCLUDE (payload)` | 0.21 ms | Index Only Scan | 36 |

`(table_id, column_id)` is 8.3x faster than `(table_id)` alone, because `column_id` supplies most of
the selectivity once a table has many columns:

```
table_id=5 only             -> 180,000 rows
column_id=7 only            ->  60,000 rows
table_id=5 AND column_id=7  ->   3,000 rows
```

With 60 columns, `column_id` contributes a 60x reduction — and the fewer tables you have, the more
of the work it is doing. `column_id` **alone** is nearly worthless (33 ms, barely better than a scan).

The covering `INCLUDE` variant is another 5x but costs 264 MB against 25 MB, and index-only scans
depend on a current visibility map, so on a table this write-heavy they decay toward heap fetches
between vacuums. Start without it.

### Why a btree on `data_file_id`

Compaction deletes stats by file, with no `table_id`:

```sql
DELETE FROM ducklake_file_column_stats WHERE data_file_id IN (...);
```

A composite index cannot serve this — Postgres 17 has no skip scan, so a non-leading `data_file_id`
is unusable. You need a second, `data_file_id`-leading index whatever you choose:

| Indexes present | DELETE 6,000 rows | Plan |
|---|---|---|
| `(table_id, column_id)` only | 139.99 ms | Seq Scan |
| `(table_id, column_id, data_file_id)` only | 138.96 ms | **Seq Scan** |
| **`(data_file_id)` btree** | **1.20 ms** | **Index Scan** |
| `(data_file_id)` BRIN | 4.10 ms | Bitmap Heap Scan |

The btree is both the fastest option measured and the one that survives contact with production.
Take it.

#### Why this used to say BRIN, and what went wrong

BRIN looked viable in the lab: `data_file_id` comes from the monotonic `next_file_id` counter and all
rows for a file are written together, so the synthetic heap was almost perfectly ordered
(correlation 0.9999642), and BRIN was only 2.9 ms behind the btree on the batch delete while costing
a 900x smaller index and far less on insert:

| Insert 60k stats rows | Time | WAL | Index size |
|---|---|---|---|
| no indexes | 57 ms | 7.8 MB | — |
| `btree(data_file_id)` only | 85 ms | 11.9 MB | 29 MB |
| `btree(table_id, column_id)` only | 72 ms | 12.0 MB | 33 MB |
| **both btree** (recommended) | **116 ms** | **16.1 MB** | **54 MB** |
| BRIN + `btree(table_id, column_id)` | 86 ms | 12.0 MB | 33 MB + 32 kB |

**In production the planner did not use the BRIN index at all** — the compaction delete ran as a
sequential scan, so none of that write saving bought anything on the read side. The lab result was
not reproduced by the real catalog.

What the measurement left out explains it: **the benchmark only ever inserted**. No compaction ran
and no stats rows were ever deleted, so the heap grew strictly append-only and the 0.9999642
correlation held by construction. That ordering is the one thing BRIN depends on, and it is exactly
what a live catalog does not provide.

The mechanism is ordinary Postgres behaviour rather than anything measured here: compaction deletes
stats rows by file, those dead tuples free space inside old low-`data_file_id` blocks, and once
vacuum reclaims it the next inserts — carrying the *highest* ids — are placed there. New ids land
behind old ones, each block range widens toward the whole id space, every range matches any
predicate, and a BRIN bitmap scan degenerates into reading everything. The planner costs that
correctly and picks the sequential scan. Compaction, the workload this index exists to serve, is
what destroys the ordering the index needed.

What was observed in production is the outcome — no index usage, a sequential scan. The
`pg_stats.correlation` value at that point was not captured; if you hit this, it is the number worth
recording alongside the plan.

A btree has none of this fragility: one entry per row, ordered by key regardless of heap layout, and
no summarisation step for a background job to remember. It costs 30 ms more per 60k inserted stats
rows (116 ms versus 86 ms) and about 29 MB. That is the price of the delete actually being indexed.

If you are diagnosing this on your own catalog, the two things worth looking at are `correlation`
for the column in `pg_stats` and whether `EXPLAIN (ANALYZE, BUFFERS)` on the compaction `DELETE`
reports an index scan at all.

### Leave `deduplicate_items` alone

It is on by default and is why `(table_id, column_id)` is affordable at all — with thousands of
files per table there are thousands of duplicate keys per pair, collapsed into posting lists:

```
dedup ON  (default)   83 ms insert,  33 MB index
dedup OFF             98 ms insert, 147 MB index
```

Two measured non-levers: `fillfactor = 100` made inserts *worse* (94 ms vs 83 ms), and
`wal_compression = lz4` left WAL volume unchanged at exactly 12.0 MB, because this workload's WAL is
new-tuple records rather than full-page images.

## `ducklake_data_file` — the file listing

`ducklake_data_file` holds the per-table file listing (one row per Parquet file); `ducklake_delete_file`
is its delete-file companion. `ducklake_list_files('<catalog>','<table>')` reads exactly these two.

It is roughly 1/60th the size of the stats table — one row per file, not per file per column — so an
index is sufficient and partitioning is not warranted. At 300k rows (100 tables x 3000 files):

| Configuration | File listing (3000 rows) |
|---|---|
| flat, no index | 9.06 ms |
| hash-partitioned(8), no index | 1.70 ms |
| **flat + `btree(table_id, begin_snapshot)`** | **0.25 ms** |
| partitioned(8) + local btree | 0.26 ms |

The index is worth 36x. Partitioning *on top of* the index is worth nothing.

## Compaction — partition values and files by size

Compaction reads the catalog on every pass: for each tier, the compactor's discovery query lists the
tables with work, and it runs `ducklake_merge_adjacent_files` for each of them; each call reads the
catalog and, when it merges, commits. Both
sides were measured on a million-file catalog — see [Method](#method) and
`tools/catalog-index-bench` (added in #560).

### What a merge does to the catalog

Captured with `log_statement = all` from the patched DuckLake (`v1.5.6-dazzleduck.5`) during one
`ducklake_merge_adjacent_files` call with `max_compacted_files` set, as the compactor always calls it:

| Step | Statement (inner `SELECT` of the `COPY`, or the DML) |
|---|---|
| plan the groups | `ducklake_data_file WHERE table_id = ? AND file_size_bytes >= ? AND file_size_bytes < ?` |
| | `ducklake_file_partition_value WHERE table_id = ?` |
| | `ducklake_delete_file WHERE table_id = ?` |
| build the file list | `ducklake_data_file`, same predicate, wider columns |
| | `ducklake_file_partition_value` — **no `WHERE` at all** (`.6`: `WHERE table_id = ?`) |
| | `ducklake_delete_file WHERE table_id = ?` |
| commit | `DELETE ... WHERE data_file_id IN (...)` on `ducklake_data_file`, `ducklake_file_column_stats`, `ducklake_delete_file`, `ducklake_file_partition_value`, `ducklake_file_variant_stats`; then inserts for the merged file |

Three things follow:

- **`end_snapshot IS NULL` is not sent.** DuckLake's own query filters on it, but the Postgres scanner
  pushes only the `table_id` and size comparisons, and applies the rest in DuckDB. A partial index on
  live files (`WHERE end_snapshot IS NULL`) is therefore never used by a merge call.
- **A merge deletes its source files' rows outright** rather than setting `end_snapshot`. History is
  not lost: the merged file stores each row's original snapshot id and starts at the oldest source
  file's snapshot, so a read at an older snapshot filters it by row. The old Parquet files wait in
  `ducklake_files_scheduled_for_deletion` for the cleanup after the retention window. Keeping the
  source rows would only leave orphans — but deleting them by `data_file_id` is a sequential scan of
  `ducklake_file_partition_value` on every commit unless that column is indexed.
- **Up to `v1.5.6-dazzleduck.5`, one read per call has no predicate.** With `max_compacted_files`
  set, the patched DuckLake limits the file list to the candidate files with
  `data_file_id IN (SELECT ... FROM candidate_files)`, which the scanner cannot push down, and drops
  the `table_id` filter it otherwise uses. `ducklake_rewrite_data_files` (the compactor's
  housekeeping) builds the same read. So every call copies the whole catalog's partition values into
  DuckDB. `v1.5.6-dazzleduck.6` keeps the `table_id` filter; see
  [What indexes cannot fix](#what-indexes-cannot-fix).

The compactor's own discovery query runs inside Postgres (one per tier and database, at most every
5 s) and reads live files in the tier's band across all tables, joined to their partition values.

### Measured

A million data files, 90% in one table and the rest across 20 small tables, two partition keys per
file, sizes across the three tier bands, churned with merge and ingest commits before measuring.
Postgres 18.4. Each configuration adds indexes to the four in [What to do](#what-to-do); every
configuration starts from an identical copy of the data. Reads are compared by buffers, because their
timings varied up to 2x between runs of the same plan on the test machine.

| Configuration (added to the four) | Commits/s | Merge commit | Ingest commit | Added index size |
|---|---|---|---|---|
| none | 88 | 163 ms | 5.6 ms | — |
| partial `data_file (table_id, file_size_bytes) WHERE end_snapshot IS NULL` + `partition_value (table_id)` | 97 | 149 ms | 5.0 ms | 40 MB |
| `data_file (table_id, file_size_bytes)` + `partition_value (table_id)` | 77 | 185 ms | 7.0 ms | 40 MB |
| **`data_file (table_id, file_size_bytes)` + `partition_value (table_id, data_file_id)`** | **687** | **9.5 ms** | **4.6 ms** | **74 MB** |
| `data_file (table_id, file_size_bytes)` + `partition_value (table_id)` + `partition_value (data_file_id)` | 626 | 10.6 ms | 5.0 ms | 79 MB |

Writes: 4 clients, 3 ingest commits to 1 merge commit. WAL per transaction did not grow with the
extra indexes (18.7 kB with none, 16.1 kB with the recommended pair).

| Read | Without | With the recommended pair |
|---|---|---|
| merge call, small table: files in the minor band | 4,518 buffers | 2,248 buffers |
| merge call, small table: files in the mega band | 4,518 buffers | 1,019 buffers |
| merge call, small table: partition values by table | 14,827 buffers (43 ms) | 7,262 buffers (8–18 ms) |
| merge call, large table: any of the above | sequential scan | sequential scan, same buffers |
| merge call: all partition values (no predicate; up to `dazzleduck.5`) | 14,827 buffers, 2M rows | unchanged |
| discovery, minor / major / mega | 129,427 buffers each | 83,046 / 73,269 / 59,163 buffers |
| query path: `table_id = ? AND begin_snapshot <= ?` | unchanged | unchanged |

### `ducklake_file_partition_value (table_id, data_file_id)`

It serves both access paths on this table:

- **The merge call's per-table read** (`table_id = ?`) through the leading column.
- **The commit's delete** (`data_file_id IN (...)`) through Postgres 18's skip scan of the leading
  column, with no heap scan. The plan reads `Index Searches: 24` and takes 0.4 ms for twelve files,
  against a sequential scan of two million rows without it. This delete is where the 17x merge-commit gain comes from.

`(table_id)` alone serves only the read, and measured no better than having no index on the write
side. Two separate indexes, `(table_id)` and `(data_file_id)`, perform the same as the composite but
cost one more index to maintain.

**On Postgres 17 and earlier**, which have no skip scan, a non-leading `data_file_id` is unusable
(see [Why a btree on `data_file_id`](#why-a-btree-on-data_file_id)). Use the two separate indexes
there.

### `ducklake_data_file (table_id, file_size_bytes)`

Not partial, because the merge calls never send `end_snapshot IS NULL`. It matches their predicate —
`table_id = ?` plus the tier's size range — so a call reads only its table's files in its band rather
than all of the table's files through `(table_id, begin_snapshot)`: half the buffers for the minor
band of a small table, a quarter for the mega band. Discovery, which has no `table_id` filter, reads
36–55% fewer buffers with it. It is the less valuable of the two, but cheap: 27 MB at a million
files. Its write cost could not be separated from run-to-run noise: the recommended pair, which
includes it, had the fastest ingest commit (4.6 ms against 5.6 ms with the four only).

`table_id` leads because the merge calls filter on it; a `file_size_bytes`-first index would suit
discovery alone and make every merge call range over every table's files in the band.

### Skew: one large table and a few small ones

The table holding most of the files gains nothing on reads. `table_id = <large>` matches most rows,
so the planner correctly keeps the sequential scan, with the same buffers in every configuration —
the plans are chosen per value because DuckLake sends `table_id` as a literal. The small tables gain
the most: without the indexes every call for a small table pays a scan of the large table's rows. The
write-side gain from the partition-value index applies to every merge commit, large table or small.

### What indexes cannot fix

Up to `v1.5.6-dazzleduck.5`, two reads in every merge call stay sequential scans whatever is indexed:
the unfiltered read of all partition values, and the large table's own partition values. A DuckLake
change has removed the first; another would shrink the second:

- **Keep the `table_id` filter** next to the candidate filter in the file-list read
  (`WHERE table_id = ? AND data_file_id IN (SELECT ... FROM candidate_files)`). The scanner pushes
  `table_id = ?` down, so Postgres returns one table's partition values — served by the index above
  for a small table — instead of the whole catalog's, and DuckDB applies the candidate filter to that.
  Done in [dazzleduck-web/ducklake#4](https://github.com/dazzleduck-web/ducklake/pull/4), released
  in `v1.5.6-dazzleduck.6`, for both the capped merge and `ducklake_rewrite_data_files`. It cut the
  read from 710 ms to 28 ms for a small table; the large table's read barely changes (721 ms to
  652 ms), since it is most of the catalog.
- **Narrow the large table's read** (not done) by also sending the candidates' `data_file_id` range
  as constants (`data_file_id BETWEEN ? AND ?`), which needs DuckLake to compute the candidates before
  it reads the partition values. Candidates are a table's oldest files in the band, so their ids are clustered.

### Why the existing indexes stay as they are

- **`ducklake_data_file (table_id, begin_snapshot)`** serves the query path,
  `table_id = ? AND begin_snapshot <= ?`. `file_size_bytes` placed after `begin_snapshot` would not
  help, since `begin_snapshot` is itself a range. It does serve the merge calls' `table_id` prefix
  when nothing better exists, which is the "without" column above.
- **`ducklake_delete_file (table_id, begin_snapshot)`** already serves the merge calls' delete-file
  reads. The commit's `DELETE ... WHERE data_file_id IN (...)` on this table is not indexed, but delete
  files are few.
- **The two `ducklake_file_column_stats` indexes** already serve the commit's stats delete
  (`data_file_id`) and are untouched by compaction's reads.

### Verifying on your catalog

```sql
SELECT relname, seq_scan, seq_tup_read, idx_scan, n_live_tup, n_dead_tup
FROM pg_stat_user_tables
WHERE relname IN ('ducklake_data_file', 'ducklake_file_partition_value');

SELECT indexrelname, idx_scan FROM pg_stat_user_indexes
WHERE indexrelname IN ('ducklake_file_partition_value_table_file', 'ducklake_data_file_table_size');
```

Compare before and an hour after. Sequential scans on `ducklake_file_partition_value` drop sharply
but not to zero: the largest table's read remains, and up to `v1.5.6-dazzleduck.5` so does the
unfiltered read.

## Why not partitioning

Partitioning works — a hash-partitioned catalog was verified end to end, with reads, writes, schema
evolution, time travel, `ducklake_merge_adjacent_files`, `ducklake_expire_snapshots` and
`ducklake_cleanup_old_files` all passing against it, data intact. It is simply the wrong tool.

**It gets worse as the catalog grows.** At 3M rows across 1000 tables, interleaved:

| | File listing | Attach-time scan (no `table_id`) |
|---|---|---|
| flat + index | **3.29 ms** | **208 ms** |
| hash-partitioned(8) + index | 4.63 ms | 429 ms |

The locality argument collapses: with 8 partitions and 1000 tables each partition still holds ~125
interleaved tables, so clustering is no better than flat, but you have paid for an 8-way `Append`.

**Partition-only, with no index, needs an impractical partition count.** Execution time is linear in
rows-per-partition:

```
n=8   -> 375,000 rows/partition -> 11.48 ms
n=64  ->  46,875 rows/partition ->  3.86 ms
n=256 ->  11,718 rows/partition ->  2.28 ms
```

At n=256 it finally matches `flat + index` (2.86 ms vs 2.85 ms) — but the attach-time scan becomes 2x
worse (434 ms vs 222 ms), planning time grows from 0.15 ms to 5.4 ms, and the write saving that
motivated it shrinks from 31% at n=8 to **7% at n=256**. To hold that read latency as the catalog
grows you must keep re-partitioning, and hash partition counts are the thing that is painful to change.

**And an index-free partitioned table is not actually available.** `ducklake_data_file` already has
`PRIMARY KEY (data_file_id)`, and Postgres refuses a unique constraint that omits the partition key:

```
ERROR: unique constraint on partitioned table must include all partitioning columns
```

So you would widen it to `(data_file_id, table_id)` and carry a local PK index on every partition.
That weakening is safe in itself — `data_file_id` uniqueness is maintained by the `next_file_id`
allocator, not the constraint — but it means the write saving above is an optimistic bound.

Finally, two of `ducklake_data_file`'s three access shapes have no `table_id` at all, so partitioning
cannot help them, and one is a bare full scan from housekeeping.

## Pruning and parallelism

Both work, and they are different things. Pruning is what matters.

Because DuckLake inlines literals (`table_id = '42'`), you get **plan-time** pruning — the best case,
with no `Append` node at all. Run-time pruning also works if the driver ever switches to prepared
statements (`Parallel Append` with `Subplans Removed: 7`).

Parallel query applies even to `COPY (SELECT ...) TO STDOUT` — it is not treated like a cursor — but
it barely helps this workload:

| Query shape | Serial | Parallel | Gain |
|---|---|---|---|
| `count(*)` across partitions | 201 ms | 84 ms (4 workers) | 2.4x |
| `SELECT *` all rows (what DuckLake does) | 234 ms | 191 ms (forced) | 1.2x |

Full row sets are exactly the shape the planner declines to parallelise; forcing it required zeroing
`parallel_tuple_cost` and `parallel_setup_cost` for a 1.2x return. Since each worker is a backend
process and `max_parallel_workers` defaults to 8 cluster-wide, a catalog serving many concurrent
clients is usually better off with `max_parallel_workers_per_gather = 0` or `1`, so metadata lookups
stay cheap and predictable. `enable_partitionwise_join` is off by default and irrelevant here, since
DuckLake never joins in Postgres.

## DuckDB as the catalog instead

A DuckDB file is faster on every axis, and disqualified for shared use.

Same DuckLake content both ways — 60-column table, 1001 files, 60,060 `file_column_stats` rows, 1002
snapshots:

| Operation | Postgres | DuckDB | Ratio |
|---|---|---|---|
| `ATTACH` (cold) | 21 ms | **2 ms** | 10x |
| `ATTACH` + `count(*)` over 1001 files | 47 ms | **13 ms** | 3.6x |
| filter on 1 column | 90 ms | **44 ms** | 2.0x |
| filter on 30 columns | 270 ms | **159 ms** | 1.7x |
| filter on 55 columns | 475 ms | **315 ms** | 1.5x |
| 1001 commits (write path) | 8.27 s | **5.73 s** | 1.4x |
| catalog size | 14 MB | **4.0 MB** | 3.5x |

Read timings have a 42 ms process-startup baseline subtracted. The advantage narrows as filter width
grows because only ~2.1 ms per column is catalog access; the rest is Parquet decode, which both pay.

The disqualifier is locking. DuckDB takes an exclusive OS lock on the catalog file for the process
lifetime, so while one process holds it, a second writer **and a `READ_ONLY` attach** both fail:

```
IO Error: Could not set lock on file "meta.ducklake":
Conflicting lock is held in .../duckdb (PID ...) by user ...
```

Two concurrent writers against the Postgres catalog both completed fine. So a DuckDB catalog suits
single-process, embedded, CI and dev use; anything with concurrent readers or writers needs Postgres.

Also note that none of the index tuning above transfers. DuckDB supports **ART only** — `BTREE`,
`HASH`, `BRIN`, `GIN`, `GIST`, `HNSW` and `ZONEMAP` are all rejected with `Unknown index type` — there
is no `PARTITION BY` at all, and on the catalog query an ART index made no difference (8 ms with and
without) while costing 0.4 s to build and 37 MB of file growth. Pruning there comes from zonemaps,
which are automatic.

## Write amplification, and the one structural lever

The indexes above cost roughly 2x on inserts into `ducklake_file_column_stats` (57 ms -> 116 ms per
60k rows with the two btrees). That is worth 8x on reads and 115x on the compaction delete, but it
has to be budgeted. The BRIN variant was cheaper on insert (86 ms) and is the obvious thing to reach
for to claw that back — it did not work in production; see
[Why a btree on `data_file_id`](#why-a-btree-on-data_file_id).

The structural fix is to write fewer stats rows, and since the table is `files x columns`, file count
is the only dial. There is no DuckLake setting to skip stats for uninteresting columns — the
available knobs are:

```
ducklake_default_data_inlining_row_limit | 10
ducklake_max_retry_count                 | 10
ducklake_retry_backoff / retry_wait_ms
ducklake_target_file_size                | NULL
ducklake_write_deletion_vectors          | false
```

So raising `ducklake_target_file_size` — or letting compaction keep up — halves the insert load on
every one of these tables for every halving of file count. Note the setting floors at the Parquet
row-group size, so very small values do not produce proportionally more files.

## Method

Postgres 17.5 and DuckDB 1.5.5 with the `ducklake` extension, in Docker on a single macOS machine,
`shared_buffers` 512 MB–1 GB.

Access patterns are real: captured from DuckLake 1.5.5 with `log_statement = all` against live
catalogs. A different DuckLake version may emit different SQL, so re-capture before relying on the
predicate table.

Index benchmarks are **synthetic**: catalog tables generated to match DuckLake's real DDL, column
types and insertion order, then populated to the stated scale. They were run on
**insert-only tables — no compaction, no file deletion, no vacuum churn** — which is what made the
BRIN result unreachable in production, and is worth remembering before trusting any other
ordering-dependent number here. They are best-of-N statement
execution times with a warm cache and a single client, excluding commit fsync. Treat them as
relative comparisons between index choices, not as absolute latency predictions. In particular:

- No concurrency was tested. If many clients hit the catalog at once, fsync and lock contention may
  dominate, and the parallelism advice above becomes more important than the index choice.
- Heap correlation drove the original BRIN recommendation, and **this caveat came true against it**:
  the benchmark never deleted a row, so correlation stayed near 1.0 artificially. A production
  catalog running compaction reuses freed space in old blocks for new ids, the planner stopped using
  the BRIN index, and the compaction delete fell back to a sequential scan. The recommendation is
  now a btree. Treat any conclusion here that rests on physical ordering as provisional until it has
  run against a catalog that is being compacted.
- The `ducklake_data_file` partitioning conclusion was tested at 300k and 3M rows, with both
  contiguous and interleaved physical layouts. Partitioning did win in one case — 100 tables with a
  scattered layout, 2.25 ms vs 1.42 ms — and lost once table count grew to 1000.

### Compaction measurements

The [Compaction](#compaction--partition-values-and-files-by-size) section was measured separately,
with `tools/catalog-index-bench` (added in #560), and avoids the two gaps above:

- **Setup:** Postgres 18.4 (the version of the target catalog) and DuckDB v1.5.6 with the patched
  DuckLake `v1.5.6-dazzleduck.5` (before the `table_id` fix), in Docker on a single macOS machine,
  `shared_buffers` 1 GB.
- **Real DDL and statements:** DuckLake created the catalog. Every read is a statement it sent during
  a `ducklake_merge_adjacent_files` call or a table scan, captured with `log_statement = all`; the
  write scripts reproduce the captured ingest and merge commits; the discovery queries are rendered
  from the compactor's source.
- **Synthetic data, with churn:** one million generated data files (90% in one table, 20 small tables,
  two partition keys, 3% retired, 1% with a delete file), then 2,000 merge and 6,000 ingest commits and
  `VACUUM ANALYZE` before any measurement, so the heap has the holes a compacted catalog has.
- **Concurrency on the write side:** pgbench, 4 clients, 30 s per configuration. Reads are
  `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)`, median of five warm runs, single client.

Read timings varied up to 2x between configurations with identical plans and buffer counts, so the
read comparison uses buffers. The data distribution is a guess at production's; check your catalog's
skew and delete-file share before generalising the read numbers. The write-side result does not
depend on skew: every merge commit deletes by `data_file_id`.
