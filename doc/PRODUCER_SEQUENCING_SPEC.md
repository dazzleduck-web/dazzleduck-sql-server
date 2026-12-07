# Durable Producer Sequencing — Design Specification

Status: **proposed**, not implemented.

A batch sent with a producer id and a producer batch id is registered in DuckLake at most once,
across server restarts and across several server instances behind a load balancer, within a
deduplication window (`retention`, 30 days by default). A batch whose id is not greater than the
last one committed for its producer is rejected, and that check commits atomically with the batch's
files. No change to the DuckLake extension is needed.

## Problem

A producer sends `x-dd-producer-id` and `x-dd-producer-batch-id` with each batch (HTTP headers,
or Flight options read in `IngestionParameters`). `BulkIngestQueue.add` rejects a batch whose id is
not greater than the last id it accepted from that producer, with `OutOfSequenceBatch`. That record
is an in-memory map, `inProgressBatchIds`, so:

1. It is lost on restart. A producer that resends a batch it never got an acknowledgement for,
   after the server restarted, has that batch registered twice.
2. It is per instance. With two instances behind a load balancer, a resend that lands on the other
   instance is accepted and registered twice.
3. It records ids when a batch is accepted, not when it is committed, so it says nothing about
   what DuckLake actually holds.

`DuckLakePostIngestionTask` registers a bucket's files, base and sidecars, with
`ducklake_add_data_files` in one transaction. The sequence check has to commit or fail with that
transaction.

## Rejected alternatives

| Alternative | Why not |
|---|---|
| A guard table in DuckLake, updated in the same transaction | Every update is a delete and an insert. Concurrent commits that update the same DuckLake table conflict, so ingestion retries constantly. |
| A `ducklake_set_commit_condition` function in the DuckLake extension | Works, and would check the condition inside the commit loop, but needs a fork of the extension (about 500 lines including tests). The fork already carries patches, and the commit loop it touches changes in most upstream releases. Worth proposing upstream; not worth carrying. |
| Single writer per queue, no lock | A writer that lost its lease but is still running can commit a duplicate during a handover. Preventing that needs a fencing token, which is a compare-and-set again. |
| Removing duplicates when reading or compacting | Hides duplicates instead of preventing them, and every query or compaction pays for it. |
| Updating the sequence table before the DuckLake commit | If the commit then fails, the batch is recorded as done but was never registered. The client's resend is rejected and the data is lost. |

## Model and its limits

1. **One lock per queue.** A Postgres advisory lock serializes the check and the commit for a
   queue across all instances. Different queues do not contend, except on the rare hash collision
   of their lock keys, which only serializes them.
2. **Batch ids increase per producer.** A batch is accepted only if its id is greater than the
   stored one. Ids may skip values.
3. **At most one batch in flight per producer.** A producer sends its next batch only after the
   previous one is acknowledged. This is the limit of the model: it is what keeps a producer's
   batches in order when the load balancer is not sticky. Without it, batch 43 can commit on one
   instance before batch 42 on another, and 42 is then rejected although it is not a duplicate.
   Resending the same batch after a timeout does not break this rule.

### Responses

The server answers every batch with one of three outcomes, and the client acts on each:

| Outcome | HTTP | Flight | Meaning | Client action |
|---|---|---|---|---|
| Committed | 200 | OK | The batch is registered | Send the next batch |
| `OutOfSequenceBatch` | 409 | `ALREADY_EXISTS` | The id is not greater than the id **confirmed committed** for the producer | Treat as success; send the next batch |
| Not committed, retry | 503 with `Retry-After` | `UNAVAILABLE` | Nothing was registered for this batch | Resend the same batch with the same id |

409 is returned only when the server knows the id was committed: from `producer_sequence` under the
lock, or from its record of ids it committed itself. It is never returned for an id that is only in
progress. That is what makes "treat 409 as success" safe.

Consequences of rule 3:

- A producer's throughput is at most one batch per acknowledgement round trip: bucket wait
  (`max_delay_ms`), the Parquet write, the lock wait and the commit. Producers that need more must
  send larger batches. Throughput across producers is unaffected.
- The server does not enforce rule 3 across instances. A client that sends several different
  batches at once may have valid batches rejected with 409 and lost. This is a documented client
  requirement (see open question 3).

## Storage

Two tables in Postgres. By default they live in the DuckLake metadata database, in a separate
schema `dazzleduck`, so DuckLake's own tables are not touched (see open question 1).

```sql
CREATE TABLE dazzleduck.producer_sequence (
    queue        VARCHAR NOT NULL,
    producer_id  VARCHAR NOT NULL,
    batch_id     BIGINT  NOT NULL,
    snapshot_id  BIGINT  NOT NULL,   -- DuckLake snapshot that last moved this row
    updated_at   TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (queue, producer_id)
);

CREATE TABLE dazzleduck.producer_sequence_pending (
    token             UUID PRIMARY KEY,
    queue             VARCHAR NOT NULL,
    producers         JSONB   NOT NULL,  -- {"producer-7": 42, "producer-9": 108}, highest id per producer
    from_snapshot_id  BIGINT  NOT NULL,  -- latest DuckLake snapshot when the row was written
    created_at        TIMESTAMPTZ NOT NULL
);
CREATE INDEX ON dazzleduck.producer_sequence_pending (queue);
```

`producer_sequence` is the source of truth for normal operation. `producer_sequence_pending`
covers the gap between the DuckLake commit and the update of `producer_sequence`; see *Recovery*.
`from_snapshot_id` bounds the search for the commit: the batch's snapshot, if it exists, is newer.

The DuckLake snapshot carries only a token in `commit_extra_info`, written with the existing
`set_commit_message`:

```json
{"dd_seq": "2f6c0f8e-3c1d-4c55-9a43-0d6a5b8e2b71"}
```

The token is about 50 bytes regardless of how many producers a bucket holds. The producer map,
which can reach about 640 KB for a bucket holding 16,000 producers, stays in Postgres and out of the
commit SQL and the snapshot history.

## Commit path

`DuckLakePostIngestionTask` changes as follows when sequencing is enabled for the queue. Three
connections from `ConnectionPool` are used: `L` holds the lock, `W` reads and writes the sequence
tables in autocommit mode, `D` runs the DuckLake transaction.

```text
D: BEGIN
D: CALL ducklake_add_data_files(...)          -- base and sidecars, as today; outside the lock
L: BEGIN
L: postgres_execute(pg, 'SET LOCAL lock_timeout = ''10s''')
L: postgres_execute(pg, 'SELECT pg_advisory_xact_lock(hashtext(''dd_seq:QUEUE''))')
                                              -- blocks; raises an error on timeout
W: resolve pending rows for the queue         -- see Recovery
W: SELECT producer_id, batch_id FROM producer_sequence
     WHERE queue = ? AND producer_id = ANY(?)  -- the bucket's producers only
   split the bucket's batches (see below); if any batch is stale:
     D: ROLLBACK, L: COMMIT, delete the files, complete each future as below
W: S = SELECT max(snapshot_id) FROM ducklake_snapshots('lake')
W: INSERT INTO producer_sequence_pending (token, queue, producers, from_snapshot_id = S)
D: CALL lake.set_commit_message('dazzleduck', 'ingest', extra_info => '{"dd_seq":"TOKEN"}')
D: COMMIT                                     -- existing retry on a concurrent delete applies
W: look up the token's snapshot id (after S)
W: upsert producer_sequence (batch_id, snapshot_id)
W: DELETE FROM producer_sequence_pending WHERE token = ?
L: COMMIT                                     -- releases the lock
```

### The check is per batch, against the lowest id

`IngestionResult.maxProducerIds()` holds only the highest id per producer in the bucket, and a
bucket can hold several batches of one producer (the in-memory check allows it, and
`combineBuckets` merges buckets). Checking the highest id would let a resent lower id through. So
the check runs over each batch in the bucket, using `Bucket.batches()` and `Bucket.futures()`,
which are aligned:

- A batch is **stale** if its id is less than or equal to the stored id of its producer.
- If no batch is stale, the bucket commits and `producer_sequence` takes the highest id per
  producer.
- If any batch is stale, nothing is committed: the batches share Parquet files, so the stale rows
  cannot be left out. Each stale batch's future fails with `OutOfSequenceBatch` (409). Every other
  batch's future fails with a retryable error (503), and its client resends it.

`IngestionResult` gains the per-batch producer ids so the commit path can do this, alongside
`maxProducerIds`.

### Lock key and timeout

The key is computed in Postgres with `hashtext('dd_seq:' || queue)`, so every instance derives the
same signed key regardless of JVM or DuckDB hashing. The queue name is embedded as an escaped
string literal.

The lock is taken with the blocking `pg_advisory_xact_lock` and `SET LOCAL lock_timeout`, both
through `postgres_execute`. `postgres_execute` discards result rows, so the non-blocking
`pg_try_advisory_xact_lock` cannot be used: a `false` result would go unseen and the instance would
proceed without the lock. With `lock_timeout`, a wait that runs out raises an error instead.

### Lock duration

`ducklake_add_data_files` reads each file's Parquet footer, which can take hundreds of milliseconds
on object storage, so it runs before the lock is taken. The lock covers only the check, the commit
and the bookkeeping: about 10 to 50 ms, or about 20 to 100 commits per second per queue. Each
commit carries a whole bucket.

If the queue is partitioned and `partition_expression` is not the producer id, one producer can
appear in several partitions, so the lock is per queue, not per partition.

### Why the lock is transaction-scoped on its own connection

The DuckDB `postgres` extension pools its Postgres connections, so a session-level
`pg_advisory_lock` could be released on a different backend than the one that took it. A
transaction-level lock (`pg_advisory_xact_lock`) is held until the DuckDB transaction on `L` ends,
and it is released by Postgres if the process dies and the backend closes.

The pending row must be committed before the DuckLake commit while the lock is still held, so it
cannot share `L`'s transaction: committing it would release the lock. Hence the separate
autocommit connection `W`.

No JDBC driver is added. The `postgres` extension is already loaded wherever the DuckLake metadata
is in Postgres, and the compactor already runs SQL through `postgres_query` on DuckLake's attached
metadata database (`CatalogSql`, `DuckDbTierCompactor`).

### Commit message call

`ducklake_set_commit_message` takes the catalog as its first argument. The spec uses the
catalog-scoped macro form, which supplies it:

```sql
CALL lake.set_commit_message('dazzleduck', 'ingest', extra_info => '{"dd_seq":"TOKEN"}');
-- same as
CALL ducklake_set_commit_message('lake', 'dazzleduck', 'ingest', extra_info => '{"dd_seq":"TOKEN"}');
```

## Recovery

A crash, or a DuckLake `COMMIT` whose outcome is unknown, between the DuckLake commit and the
update of `producer_sequence` leaves a pending row.

### Resolving a pending row

Always while holding the queue's lock. A pending row seen by the lock holder cannot belong to a
commit in progress, because that commit would hold the lock:

```sql
SELECT snapshot_id FROM ducklake_snapshots('lake')
WHERE snapshot_id > ?                              -- the row's from_snapshot_id
  AND commit_extra_info = '{"dd_seq":"TOKEN"}'
```

- **The token is found:** the batch was committed. Apply the row's producers to
  `producer_sequence` with that snapshot id, then delete the pending row.
- **The token is not found, and every snapshot after `from_snapshot_id` still exists:** the batch
  was not committed. Delete the pending row. "Still exists" means the oldest snapshot in
  `ducklake_snapshots` is not newer than `from_snapshot_id + 1`.
- **The token is not found, but snapshots after `from_snapshot_id` have been expired:** the outcome
  cannot be known. Keep the row, log an error and count it in the queue's stats for an operator to
  resolve. Recovery does not guess: guessing "committed" can lose a batch, and guessing "not
  committed" can duplicate one.

`from_snapshot_id` is always set, so a queue's first sequenced commit, or a queue whose
`producer_sequence` rows were all removed by retention, is searched correctly.

### When rows are resolved

1. **Before each commit**, for the queue being committed, as in the commit path.
2. **By a sweep**, every `recovery_interval` (60 s by default) and once at startup, on every
   instance. For each queue with pending rows older than `recovery_interval`, the sweep takes the
   queue's lock (with the same timeout) and resolves them. A queue that has gone quiet therefore
   has its rows resolved within a minute or two, not on its next commit.

The sweep is what makes snapshot expiry safe. The compactor expires snapshots after hours or days;
the sweep resolves a row within about two `recovery_interval`s. Expiry would have to run with a
retention shorter than that before the third case could occur, and startup rejects a
`recovery_interval` longer than one hour to keep that margin.

A DuckLake commit that fails with a known outcome (a statement or the commit was rejected) is
handled in the same lock scope: the pending row is deleted before the lock is released.

## In-memory check

`BulkIngestQueue` keeps two records per producer instead of one:

| Record | Filled from | A new batch with an id at or below it gets |
|---|---|---|
| `committedBatchIds` | `producer_sequence` when the queue starts, then every commit this instance makes | 409, `OutOfSequenceBatch` |
| `inProgressBatchIds` | Batches accepted and not yet committed (today's map) | 503, retry |

A batch whose id is at or below the in-progress id but above the committed id is a resend of a
batch that may still fail, so it is never answered with 409. Today's `rollbackProducerSequences`
keeps rolling `inProgressBatchIds` back when a write fails.

Both records are a pre-check, so most resends are rejected before any Parquet is written. With
several instances `committedBatchIds` lags behind the other instances' commits; the check under the
lock is the authoritative one.

## Errors

| Case | Result |
|---|---|
| A batch's id is at or below its producer's stored id | That batch fails with `OutOfSequenceBatch`: 409 over HTTP (today it falls through to 400 in `IngestionService.getErrorStatus`), `ALREADY_EXISTS` over Flight through `ErrorHandling`. The body names the stored and the proposed id. |
| Other batches in a bucket that held a stale batch | 503 with `Retry-After` / `UNAVAILABLE`. Nothing was registered, and the files are deleted, as for `FilesNotRegisteredException`. |
| A resend of an id that is only in progress | 503 with `Retry-After` / `UNAVAILABLE`. |
| Lock not acquired within `lock_timeout_ms` | The whole bucket fails with 503 / `UNAVAILABLE`. Nothing was registered. |
| Postgres unreachable | Same as a lock timeout. |
| A pending row whose outcome cannot be known | Logged as an error and counted in the queue's stats; the row is kept. |

## Configuration

Per queue, in `ingestion_queue_table_mapping` and the dynamic queue registry:

```hocon
producer_sequencing = true   # default false: today's behaviour
```

Global, under `ingestion.producer_sequencing`:

| Key | Default | Meaning |
|---|---|---|
| `schema` | `dazzleduck` | Postgres schema that holds the two tables |
| `lock_timeout_ms` | `10000` | Longest wait for a queue's lock |
| `recovery_interval` | `60s` | How often the sweep resolves pending rows; at most `1h` |
| `retention` | `30d` | `producer_sequence` rows not updated for this long are deleted. This is the deduplication window. |

Startup fails if `producer_sequencing` is set on a queue whose DuckLake metadata is not in
Postgres. For SQLite or DuckDB-file metadata, a single process owns the catalog and a JVM lock per
queue would be enough; that is left for later (open question 2).

### Deduplication window

Deduplication lasts as long as a producer's row lasts. A producer idle for longer than `retention`
loses its row, and a batch it resends after that is accepted again. The guarantee is therefore "at
most once within `retention` of the producer's last commit". Choose `retention` longer than the
longest time a producer may be down and then resend an unacknowledged batch.

## Client

`dazzleduck-sql-client` and `dazzleduck-sql-client-grpc` do not send producer headers today. Both
need:

1. A producer id and an increasing batch id on every batch.
2. At most one batch in flight per producer: wait for the outcome before sending the next batch.
3. The three outcomes handled as in *Responses*: 409 or `ALREADY_EXISTS` is success; 503,
   `UNAVAILABLE` or 429 means resend the same batch with the same id after `Retry-After`.

To be deduplicated across its own restarts, a producer needs a stable id and must continue its
batch ids above the stored one. Either derive the batch id from the source's position (a Kafka
offset, a file offset) or read it from the server at startup:

```text
GET /v1/ingest/sequence?ingestion_queue=QUEUE&producer_id=PRODUCER
-> {"batch_id": 42, "snapshot_id": 1187}
```

A producer that takes a new id on every start needs neither, but is not deduplicated across its own
restarts.

## Housekeeping

The compactor's housekeeping deletes `producer_sequence` rows not updated for longer than
`retention`. It does not touch `producer_sequence_pending`: pending rows are only resolved by the
check under the queue's lock (commit path or sweep), never deleted unchecked.

## Testing

1. Two `DuckLakePostIngestionTask`s on separate threads committing the same queue with interleaved
   producer ids: no duplicate registration, no lost batch, `producer_sequence` never decreases.
2. A crash between the DuckLake commit and the `producer_sequence` update (a hook after the
   commit), on a queue's **first** sequenced commit: the next commit, on another task, finds the
   token and applies the pending row.
3. The same crash on a queue that then receives no traffic: the sweep resolves the row within two
   `recovery_interval`s.
4. A pending row whose snapshot range was expired: the row is kept and reported, not deleted.
5. A DuckLake commit that fails: the pending row is deleted and the batch can be resent.
6. A bucket with one stale batch and new batches from other producers: the stale batch gets 409,
   the others get 503, nothing is registered, the files are deleted, and the resent batches commit.
7. A bucket holding a resent id below the stored one and a new id above it, for one producer: the
   resend gets 409 and the new batch gets 503.
8. A resend of a batch that is still in progress on the same instance: 503, never 409; if the
   original then fails, the resend commits.
9. A lock held by another connection beyond `lock_timeout_ms`: 503, nothing registered.
10. End to end over HTTP and Flight against Testcontainers Postgres: 409 and `ALREADY_EXISTS`, 503
    and `UNAVAILABLE`.

## To verify before implementing

1. Within one DuckDB transaction, `postgres_execute` keeps using the same Postgres backend until
   `COMMIT`, so `pg_advisory_xact_lock` is held for the whole transaction, and `SET LOCAL` applies
   to the lock statement that follows it. If it does not, use a dedicated JDBC connection
   (`org.postgresql:postgresql`) holding a session-level lock instead.
2. Advisory locks can be taken in the transactions the `postgres` extension opens, including
   read-only ones.
3. `lock_timeout` applies to waits on advisory locks, so a blocked `pg_advisory_xact_lock` raises
   an error rather than waiting forever.

A test against Testcontainers Postgres with two threads on the same queue settles all three.

The snapshot id written to `producer_sequence.snapshot_id` is looked up by token after the commit,
not taken from `ducklake_last_committed_snapshot`, which is per catalog rather than per connection
and so can report another queue's commit.

## Open questions

1. Should the sequence tables live in the DuckLake metadata database (no new connection settings)
   or in a separate database (no extra objects in the catalog's database)?
2. Is sequencing needed for SQLite or DuckDB-file metadata, with a JVM lock?
3. Should the server refuse a second in-flight batch with a different id from the same producer on
   one instance, to catch clients that break rule 3 early?

## Estimate

| Part | Lines |
|---|---|
| Lock, per-batch check, pending row and recovery in the commit path; configuration | 250 |
| Recovery sweep | 50 |
| Committed and in-progress records in `BulkIngestQueue`; per-batch ids in `IngestionResult` | 50 |
| `OutOfSequenceBatch` mapping to 409 and `ALREADY_EXISTS`, retryable 503; stats | 50 |
| Clients: producer and batch ids, one batch in flight, the three outcomes | 100 |
| Sequence endpoint and housekeeping | 60 |
| Tests | 350 |
