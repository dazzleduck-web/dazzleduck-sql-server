# Durable Producer Sequencing — Design Specification

Status: **proposed**, not implemented.

A batch sent with a producer id and a producer batch id is registered in DuckLake at most once,
across server restarts and across several server instances behind a load balancer. A batch whose
id is not greater than the last one committed for its producer is rejected, and that check commits
atomically with the batch's files. No change to the DuckLake extension is needed.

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
   queue across all instances. Different queues do not contend.
2. **Batch ids increase per producer.** A batch is accepted only if its id is greater than the
   stored one. Ids may skip values.
3. **At most one batch in flight per producer.** A producer sends its next batch only after the
   previous one is acknowledged. This is the limit of the model: it is what keeps a producer's
   batches in order when the load balancer is not sticky. Without it, batch 43 can commit on one
   instance before batch 42 on another, and 42 is then rejected although it is not a duplicate.

Consequences of rule 3:

- A rejected batch is always a resend of a batch that was already committed, so the client treats
  a rejection as success.
- A producer's throughput is at most one batch per acknowledgement round trip: bucket wait
  (`max_delay_ms`), the Parquet write, the lock wait and the commit. Producers that need more must
  send larger batches. Throughput across producers is unaffected.
- The server does not enforce rule 3 across instances. A client that sends several batches at once
  may have valid batches rejected. This is a documented client requirement.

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
    token       UUID PRIMARY KEY,
    queue       VARCHAR NOT NULL,
    producers   JSONB   NOT NULL,     -- {"producer-7": 42, "producer-9": 108}
    created_at  TIMESTAMPTZ NOT NULL
);
CREATE INDEX ON dazzleduck.producer_sequence_pending (queue);
```

`producer_sequence` is the source of truth for normal operation. `producer_sequence_pending`
covers the gap between the DuckLake commit and the update of `producer_sequence`; see *Recovery*.

The DuckLake snapshot carries only a token in `commit_extra_info`, written with the existing
`ducklake_set_commit_message`:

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
L: pg_try_advisory_xact_lock(hash(queue))     -- loop with backoff, overall timeout
W: recover pending rows for the queue         -- see Recovery
W: SELECT producer_id, batch_id FROM producer_sequence
     WHERE queue = ? AND producer_id = ANY(?)  -- the bucket's producers only
   any stored batch_id >= proposed            -> D: ROLLBACK, L: COMMIT, reject (see Errors)
W: INSERT INTO producer_sequence_pending (token, queue, producers)
D: CALL ducklake_set_commit_message('dazzleduck', 'ingest', extra_info => '{"dd_seq":"TOKEN"}')
D: COMMIT                                     -- existing retry on a concurrent delete applies
W: upsert producer_sequence (batch_id, snapshot_id of the new snapshot)
W: DELETE FROM producer_sequence_pending WHERE token = ?
L: COMMIT                                     -- releases the lock
```

The proposed batch id per producer is `IngestionResult.maxProducerIds()`, which already holds the
highest id each producer has in the bucket.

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
metadata database (`CatalogSql`, `DuckDbTierCompactor`). The lock is taken with `postgres_execute`,
because `postgres_query` wraps its SQL in `COPY (SELECT ...)`.

## Recovery

A crash, or a DuckLake `COMMIT` whose outcome is unknown, between the DuckLake commit and the
update of `producer_sequence` leaves a pending row. Because commits for a queue are serialized, at
most one pending row per queue is unresolved at a time.

Before reading `producer_sequence`, the lock holder resolves every pending row of the queue:

```sql
SELECT snapshot_id, commit_extra_info
FROM ducklake_snapshots('lake')
WHERE snapshot_id > ?            -- the queue's highest producer_sequence.snapshot_id
```

- The token appears in a snapshot: the batch was committed. Apply the row's producers to
  `producer_sequence` with that snapshot id, then delete the pending row.
- The token does not appear: the batch was not committed. Delete the pending row.

This runs on whichever instance takes the lock next, so recovery does not depend on the crashed
instance coming back. Snapshot expiry by the compactor is safe: it removes only old snapshots, and
a pending row is resolved by the next commit for its queue.

A DuckLake commit that fails with a known outcome (the statement or the commit was rejected) is
handled in the same lock scope: the pending row is deleted before the lock is released.

## Errors

| Case | Result |
|---|---|
| Any producer in the bucket is stale | The whole bucket is rejected: the DuckLake transaction is rolled back and the written files are deleted, as for `FilesNotRegisteredException`. Each batch's future fails with `OutOfSequenceBatch`. |
| `OutOfSequenceBatch` over HTTP | **409 Conflict** (today it falls through to 400 in `IngestionService.getErrorStatus`). The body names the stored and the proposed batch id. |
| `OutOfSequenceBatch` over Flight | `ALREADY_EXISTS`, through `ErrorHandling`. |
| Lock not acquired within the timeout | The bucket fails as a retryable error: 503 over HTTP, `UNAVAILABLE` over Flight. Nothing was registered. |
| Postgres unreachable | Same as a lock timeout. |

A bucket can hold batches from several producers, so one stale producer fails the others' batches
too. Under rule 3 a stale batch is a resend that the in-memory check usually catches before the
batch is written, so this is rare; the affected clients retry and their batches are accepted.

## In-memory check

`BulkIngestQueue.inProgressBatchIds` stays as a pre-check, so most resends are rejected before any
Parquet is written. When a queue starts, it is filled from `producer_sequence` for that queue. With
several instances it goes stale, and the check under the lock is the authoritative one.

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
| `retention` | `30d` | `producer_sequence` rows not updated for this long are deleted |

Startup fails if `producer_sequencing` is set on a queue whose DuckLake metadata is not in
Postgres. For SQLite or DuckDB-file metadata, a single process owns the catalog and a JVM lock per
queue would be enough; that is left for later (open question 2).

## Client

`dazzleduck-sql-client` and `dazzleduck-sql-client-grpc` do not send producer headers today. Both
need:

1. A producer id and an increasing batch id on every batch.
2. At most one batch in flight per producer: wait for the acknowledgement before sending the next.
3. 409 or `ALREADY_EXISTS` from `OutOfSequenceBatch` treated as success.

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

Producers with short-lived ids leave rows behind. The compactor's housekeeping deletes
`producer_sequence` rows older than `retention`, and pending rows older than a day whose queue has
had no commit since (normally none exist).

## Testing

1. Two `DuckLakePostIngestionTask`s on separate threads committing the same queue with interleaved
   producer ids: no duplicate registration, no lost batch, `producer_sequence` never decreases.
2. Crash between the DuckLake commit and the `producer_sequence` update (a `beforeCommit`-style
   hook after the commit): the next commit, on another task, applies the pending row.
3. A DuckLake commit that fails: the pending row is deleted and the batch can be resent.
4. A stale producer in a mixed bucket: the whole bucket is rejected, the files are deleted, and
   each future fails with `OutOfSequenceBatch`.
5. A lock timeout: 503, nothing registered.
6. End to end over HTTP and Flight against Testcontainers Postgres: 409 and `ALREADY_EXISTS`.

## To verify before implementing

1. Within one DuckDB transaction, `postgres_execute` keeps using the same Postgres backend until
   `COMMIT`, so `pg_advisory_xact_lock` is held for the whole transaction. If it does not, use a
   dedicated JDBC connection (`org.postgresql:postgresql`) holding a session-level lock instead.
2. Advisory locks can be taken in the transactions the `postgres` extension opens, including
   read-only ones.
A test against Testcontainers Postgres with two threads on the same queue settles both.

The snapshot id written to `producer_sequence.snapshot_id` is looked up by token after the commit,
not taken from `ducklake_last_committed_snapshot`, which is per catalog rather than per connection
and so can report another queue's commit:

```sql
SELECT snapshot_id FROM ducklake_snapshots('lake')
WHERE snapshot_id > ? AND commit_extra_info = '{"dd_seq":"TOKEN"}'
```

## Open questions

1. Should the sequence tables live in the DuckLake metadata database (no new connection settings)
   or in a separate database (no extra objects in the catalog's database)?
2. Is sequencing needed for SQLite or DuckDB-file metadata, with a JVM lock?
3. Should the server refuse a second in-flight batch from the same producer on one instance, to
   catch clients that break rule 3 early?

## Estimate

| Part | Lines |
|---|---|
| Lock, sequence check, pending row and recovery in the commit path; configuration | 200 |
| `OutOfSequenceBatch` mapping to 409 and `ALREADY_EXISTS`; stats | 40 |
| Clients: producer and batch ids, one batch in flight, rejection treated as success | 100 |
| Sequence endpoint and housekeeping | 60 |
| Tests | 250 |
