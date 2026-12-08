# Durable Producer Sequencing — Design Specification

Status: **proposed**, not implemented. Two designs are described: **option A**, most of this
document, which needs no change to the DuckLake extension, and **option B**, a commit condition in
the patched DuckLake extension the images already ship (see *Option B* near the end). One of them
must be chosen before implementation starts.

A batch sent with a producer id and a producer batch id is registered in DuckLake at most once,
across server restarts and across several server instances behind a load balancer, within a
deduplication window (`retention`, 30 days by default). A batch whose id is not greater than the
last one committed for its producer is rejected, and that check commits atomically with the batch's
files. Under option A, no change to the DuckLake extension is needed.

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
| A `ducklake_set_commit_condition` function in the DuckLake extension | Not rejected: described as *Option B* below, to be weighed against option A before implementation. |
| Single writer per queue, no lock | A writer that lost its lease but is still running can commit a duplicate during a handover. Preventing that needs a fencing token, which is a compare-and-set again. The advisory lock below has the same weakness, and *The lock is not a fence* explains how recovery covers it. |
| Removing duplicates when reading or compacting | Hides duplicates instead of preventing them, and every query or compaction pays for it. |
| Updating the sequence table before the DuckLake commit | If the commit then fails, the batch is recorded as done but was never registered. The client's resend is rejected and the data is lost. |

The sections from *Model and its limits* to *To verify before implementing* describe option A.
*Model and its limits*, *Responses*, *In-memory check*, *Client* and the per-batch handling in
*Two checks, and what is excluded* apply to option B as well.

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

On a queue with `producer_sequencing = true`, the server answers every batch with one of three
outcomes, and the client acts on each:

| Outcome | HTTP | Flight | Meaning | Client action |
|---|---|---|---|---|
| Committed | 200 | OK | The batch is registered | Send the next batch |
| `BatchAlreadyCommitted` | 409 | `ALREADY_EXISTS` | The id is not greater than the id **confirmed committed** for the producer | Treat as success; send the next batch |
| Not committed, retry | 503 with `Retry-After` | `UNAVAILABLE` | This batch is not known to be registered | Resend the same batch with the same id |

Every failure that is not `BatchAlreadyCommitted` is reported as the third outcome, including a
DuckLake commit whose outcome is unknown: the pending row (see *Recovery*) makes the resend safe.

`BatchAlreadyCommitted` is a new exception type, raised only on sequenced queues and only when the
server knows the id was committed: from `producer_sequence`, or from its own record of ids it
committed. It is never raised for an id that is only in progress. That is what makes "treat 409 as
success" safe. A queue without sequencing never returns 409.

`OutOfSequenceBatch` keeps meaning "an earlier batch with this id or a higher one is still in
progress". On every queue, sequenced or not, it becomes 503 / `UNAVAILABLE` (today it falls
through to 400 in `IngestionService.getErrorStatus`), so a client resends rather than gives up.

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

When sequencing is enabled for the queue, the write task and `DuckLakePostIngestionTask` change as
follows. Three connections from `ConnectionPool` are used: `L` holds the lock, `W` reads and writes
the sequence tables in autocommit mode, `D` runs the DuckLake transaction.

```text
-- before the bucket is written, no lock
W: SELECT producer_id, batch_id FROM producer_sequence WHERE queue = ? AND producer_id = ANY(?)
   batches at or below the stored id: fail with BatchAlreadyCommitted (409), drop from the bucket
write the remaining batches to Parquet, as today

-- registration
D: BEGIN
D: CALL ducklake_add_data_files(...)          -- base and sidecars, as today; outside the lock
L: BEGIN
L: postgres_execute(pg, 'SET LOCAL idle_in_transaction_session_timeout = 0')
L: postgres_execute(pg, 'SET LOCAL lock_timeout = ''10s''')
L: postgres_execute(pg, 'SELECT pg_advisory_xact_lock(hashtext(''dd_seq:QUEUE''))')
                                              -- blocks; raises an error on timeout
W: resolve pending rows for the queue         -- see Recovery
W: SELECT producer_id, batch_id FROM producer_sequence
     WHERE queue = ? AND producer_id = ANY(?)  -- again, now authoritative
   classify every batch (see below); if any batch is excluded:
     D: ROLLBACK, L: COMMIT, delete the files, settle the excluded batches,
     write the rest again as a new bucket
W: S = SELECT max(snapshot_id) FROM ducklake_snapshots('lake')
W: INSERT INTO producer_sequence_pending (token, queue, producers, from_snapshot_id = S)
D: CALL lake.set_commit_message('dazzleduck', 'ingest', extra_info => '{"dd_seq":"TOKEN"}')
D: COMMIT
W: look up the token's snapshot id (after S)
W: upsert producer_sequence: batch_id = GREATEST(stored, new), snapshot_id
W: DELETE FROM producer_sequence_pending WHERE token = ?
L: COMMIT                                     -- releases the lock
```

### Two checks, and what is excluded

The check before the write uses `producer_sequence` without the lock. `producer_sequence` only ever
holds committed ids and only increases, so a batch at or below it is certainly a duplicate and can
be answered with 409 at once, before any Parquet is written. This removes almost all resends from
buckets. It may miss a commit that another instance makes after the read; the check under the lock
catches those.

The check under the lock runs over each batch in the bucket, using `Bucket.batches()` and
`Bucket.futures()`, which are aligned. It does not use `IngestionResult.maxProducerIds()`, which
holds only the highest id per producer: a bucket can hold several batches of one producer (the
in-memory check allows it, and `combineBuckets` merges buckets), and checking the highest id would
let a resent lower id through. `IngestionResult` gains the per-batch producer ids. A batch is
**excluded** if:

- its id is at or below its producer's stored id: it fails with `BatchAlreadyCommitted` (409); or
- its producer appears in a pending row that recovery could not yet resolve (see *The lock is not
  a fence*): it fails with 503, and the client resends it later.

If no batch is excluded, the bucket commits and `producer_sequence` takes the highest id per
producer.

If any batch is excluded, nothing is committed, because the batches share Parquet files and the
excluded rows cannot be left out. The excluded batches are settled as above, and **the other
batches are written again by the server as a new bucket**, keeping their futures; their clients
see nothing but extra latency. This needs the batches' input kept until the bucket commits; today a
failed bucket is dropped and every future fails (`BulkIngestQueue`, after
`rollbackProducerSequences`), so this resubmission is new. A resubmitted bucket that hits another
exclusion is resubmitted again, at most `max_resubmits` times (3 by default), after which its
batches fail with 503.

Because the check before the write removes known duplicates, an exclusion under the lock needs a
resend to race a commit on another instance, or an unresolved pending row. It costs one Parquet
write of the bucket, not a failed request for every producer in it.

### Lock key and timeout

The key is computed in Postgres with `hashtext('dd_seq:' || queue)`, so every instance derives the
same signed key regardless of JVM or DuckDB hashing.

The queue name sits in a Postgres string literal, which itself sits in the DuckDB string literal
passed to `postgres_execute`. It is therefore escaped twice: single quotes are doubled for the
Postgres literal, and the result is doubled again for the DuckDB literal. The name of a queue with
`producer_sequencing = true` is also validated against `[A-Za-z0-9_.-]+` when the queue is defined,
so the escaping is a second line of defence. Queues without sequencing are not affected.

The lock is taken with the blocking `pg_advisory_xact_lock` and `SET LOCAL lock_timeout`, both
through `postgres_execute`. `postgres_execute` discards result rows, so the non-blocking
`pg_try_advisory_xact_lock` cannot be used: a `false` result would go unseen and the instance would
proceed without the lock. With `lock_timeout`, a wait that runs out raises an error instead.

### Lock duration

`ducklake_add_data_files` reads each file's Parquet footer, which can take hundreds of milliseconds
on object storage, so it runs before the lock is taken. The lock covers the check, the commit and
the bookkeeping: about 10 to 50 ms, or about 20 to 100 commits per second per queue. Each commit
carries a whole bucket.

When the DuckLake `COMMIT` conflicts with a concurrent delete, today's retry
(`DuckLakePostIngestionTask.addFilesInTransaction`) runs the whole registration again on a new
connection. Under sequencing, the retry stays inside the lock and every attempt:

1. runs `ducklake_add_data_files` again,
2. calls `set_commit_message` with the **same token** (the pending row is unchanged), and
3. commits.

Retries add their footer reads and backoff (20 ms or more per attempt, up to 5 attempts) to the
lock duration. They happen only when a delete, such as a retention job's, commits on the same
table at the same moment, so the extra time is rare.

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

`L` is idle in its transaction while `D` commits, so `SET LOCAL idle_in_transaction_session_timeout
= 0` keeps a server-side timeout from ending it. Connection poolers in transaction mode (for
example pgbouncer with `pool_mode = transaction`) are not supported between the server and the
metadata database.

No JDBC driver is added. The `postgres` extension is already loaded wherever the DuckLake metadata
is in Postgres, and the compactor already runs SQL through `postgres_query` on DuckLake's attached
metadata database (`CatalogSql`, `DuckDbTierCompactor`).

### The lock is not a fence

The lock lives on `L`'s Postgres backend, and the commit runs on `D`. If `L`'s backend goes away
(a TCP reset, an operator killing it, the extension dropping the connection) while `D` is still
committing, Postgres releases the lock and the writer is not told. Another instance can then take
the lock while the first commit may still land. This is the handover race of the single-writer
design, and the lock alone cannot prevent it.

It is covered by the pending row, which the writer commits before its DuckLake commit, and by a
**commit deadline**:

- Recovery never decides "not committed" for a pending row younger than `commit_deadline`
  (10 minutes by default). Such a row is **unresolved**: the instance holding the lock leaves it in
  place, and every batch in its bucket whose producer appears in the row is excluded with 503.
- `commit_deadline` must be longer than the longest a DuckLake commit can take: DuckLake's own
  retries (`ducklake_max_retry_count` with its backoff) plus the metadata statements. Startup
  checks it against those settings.
- Once a pending row is older than `commit_deadline`, the commit that wrote it has either landed or
  failed for good, so the token lookup is final.
- The writer that lost its lock still finishes its bookkeeping. Its `producer_sequence` upsert
  uses `GREATEST`, so it cannot move a row backwards, and deleting its own pending row is
  harmless.

So a lost lock can delay a producer's batches by up to `commit_deadline`, but cannot duplicate them.

### Commit message call

`ducklake_set_commit_message` takes the catalog as its first argument. The spec uses the
catalog-scoped macro form, which supplies it:

```sql
CALL lake.set_commit_message('dazzleduck', 'ingest', extra_info => '{"dd_seq":"TOKEN"}');
-- same as
CALL ducklake_set_commit_message('lake', 'dazzleduck', 'ingest', extra_info => '{"dd_seq":"TOKEN"}');
```

## Recovery

A crash, a lost lock, or a DuckLake `COMMIT` whose outcome is unknown, between the pending row and
the update of `producer_sequence`, leaves a pending row.

### Resolving a pending row

Always while holding the queue's lock:

```sql
-- 1. the commit, if it landed
SELECT snapshot_id FROM ducklake_snapshots('lake')
WHERE snapshot_id > ?                              -- the row's from_snapshot_id
  AND commit_extra_info = '{"dd_seq":"TOKEN"}';

-- 2. no snapshot after from_snapshot_id is missing
SELECT count(*) = max(snapshot_id) - ? FROM ducklake_snapshots('lake')
WHERE snapshot_id > ?;                             -- both: the row's from_snapshot_id
```

Snapshot ids are consecutive, so query 2 is true exactly when every snapshot after
`from_snapshot_id` still exists. Comparing only the oldest snapshot would miss a snapshot expired
by version (`ducklake_expire_snapshots` with `versions`), which leaves a gap in the middle.

| Token found | Range complete | Row age | Decision |
|---|---|---|---|
| yes | any | any | **Committed.** Apply the row's producers to `producer_sequence` with that snapshot id (`GREATEST`), delete the row. |
| no | yes | at least `commit_deadline` | **Not committed.** Delete the row. |
| no | yes | under `commit_deadline` | **Unresolved.** Keep the row; its producers' batches are excluded with 503. |
| no | no | any | **Unknowable.** Keep the row, log an error and count it in the queue's stats for an operator. Its producers' batches are excluded with 503 until the operator removes or applies the row. |

Recovery never guesses: guessing "committed" can lose a batch, and guessing "not committed" can
duplicate one. `from_snapshot_id` is always set, so a queue's first sequenced commit, or a queue
whose `producer_sequence` rows were all removed by retention, is searched correctly.

A DuckLake commit that fails with a known outcome (a statement or the commit was rejected) is
handled in the same lock scope: the pending row is deleted before the lock is released.

### When rows are resolved

1. **Before each commit**, for the queue being committed, as in the commit path.
2. **By a sweep**, every `recovery_interval` (60 s by default) and once at startup, on every
   instance. For each queue with pending rows older than `recovery_interval`, the sweep takes the
   queue's lock (with the same timeout) and resolves them. A queue that has gone quiet therefore
   has its rows resolved soon after `commit_deadline`, not on its next commit.
3. **By the sequence endpoint**, for the queue it is asked about (see *Client*).

### Snapshot expiry

A pending row is resolvable only while the snapshots after its `from_snapshot_id` exist. The
compactor's snapshot expiry therefore never expires a snapshot newer than the oldest
`from_snapshot_id` in `producer_sequence_pending` of that catalog: before calling
`ducklake_expire_snapshots`, it lowers its `older_than` to that snapshot's time when the sequencing
schema exists. A pending row that stays unresolved, for example because Postgres was unreachable
for a long time, then holds expiry back instead of becoming unknowable. The compactor logs when it
does so. The *Unknowable* case remains only for expiry run by hand.

## In-memory check

`BulkIngestQueue` keeps two records per producer instead of one:

| Record | Filled from | A new batch with an id at or below it gets |
|---|---|---|
| `committedBatchIds` | Entries of `producer_sequence` loaded lazily for each producer the queue sees, then every commit this instance makes | 409, `BatchAlreadyCommitted` |
| `inProgressBatchIds` | Batches accepted and not yet committed (today's map) | 503, `OutOfSequenceBatch` |

A batch whose id is at or below the in-progress id but above the committed id is a resend of a
batch that may still fail, so it is never answered with 409. Today's `rollbackProducerSequences`
keeps rolling `inProgressBatchIds` back when a write fails.

Both records are bounded, least-recently-used maps, like today's `inProgressBatchIds`. Today's
limit, `MAX_PRODUCER_IDS = 10000`, is below the 16,000 producers this feature targets, so it
becomes configurable (`max_producer_ids`, default 20000). An entry of `committedBatchIds` also
expires after `retention`, so the map never answers 409 for a producer whose row housekeeping has
deleted. An evicted entry only means a resend is caught by the checks against `producer_sequence`
instead.

Both records are a pre-check. With several instances `committedBatchIds` lags behind the other
instances' commits; the checks against `producer_sequence` are the authoritative ones.

## Errors

| Case | Result |
|---|---|
| A batch's id is at or below its producer's committed id | `BatchAlreadyCommitted`: 409 over HTTP, `ALREADY_EXISTS` over Flight through `ErrorHandling`. The body names the stored and the proposed id. |
| A batch's id is at or below an id still in progress | `OutOfSequenceBatch`: 503 with `Retry-After` / `UNAVAILABLE`, on every queue. |
| Other batches of a bucket in which a batch was excluded under the lock | Written again by the server as a new bucket; after `max_resubmits`, 503. |
| A batch whose producer has an unresolved or unknowable pending row | 503 with `Retry-After` / `UNAVAILABLE`. |
| Lock not acquired within `lock_timeout_ms`, or Postgres unreachable | The whole bucket fails with 503 / `UNAVAILABLE`. Nothing was registered and the files are deleted, as for `FilesNotRegisteredException`. |
| The DuckLake `COMMIT` fails with an unknown outcome | 503 / `UNAVAILABLE` (today a plain `RuntimeException`, which maps to 400). The files are kept, since they may be registered, and the pending row stays for recovery. The client's resend is then accepted or answered 409. |
| A pending row whose outcome cannot be known | Logged as an error and counted in the queue's stats; the row is kept. |

## Configuration

Per queue, in `ingestion_queue_table_mapping` and the dynamic queue registry:

```hocon
producer_sequencing = true   # default false: today's behaviour, except OutOfSequenceBatch becomes 503
```

Global, under `ingestion.producer_sequencing`:

| Key | Default | Meaning |
|---|---|---|
| `schema` | `dazzleduck` | Postgres schema that holds the two tables |
| `lock_timeout_ms` | `10000` | Longest wait for a queue's lock |
| `commit_deadline` | `10m` | Age after which a pending row's commit is settled; must exceed the longest DuckLake commit |
| `recovery_interval` | `60s` | How often the sweep resolves pending rows |
| `max_resubmits` | `3` | Times the server writes a bucket again after exclusions |
| `max_producer_ids` | `20000` | Size of each in-memory record per queue |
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
-> 200 {"batch_id": 42, "snapshot_id": 1187}
-> 503 with Retry-After, while the producer has an unresolved pending row
```

The endpoint takes the queue's lock and resolves the queue's pending rows before it reads
`producer_sequence`. Reading it without doing so could report an id below one already committed:
the producer would reuse that id for new data, which would then be answered 409 and lost. If the
producer appears in a pending row that stays unresolved or unknowable, the endpoint answers 503.

A producer that takes a new id on every start needs neither, but is not deduplicated across its own
restarts.

## Housekeeping

The compactor's housekeeping:

1. deletes `producer_sequence` rows not updated for longer than `retention`;
2. limits snapshot expiry to keep every pending row resolvable (see *Snapshot expiry*).

It never deletes `producer_sequence_pending` rows: they are only resolved by the check under the
queue's lock (commit path, sweep or sequence endpoint).

## Testing

1. Two `DuckLakePostIngestionTask`s on separate threads committing the same queue with interleaved
   producer ids: no duplicate registration, no lost batch, `producer_sequence` never decreases.
2. A crash between the DuckLake commit and the `producer_sequence` update (a hook after the
   commit), on a queue's **first** sequenced commit: the next commit, on another task, finds the
   token and applies the pending row.
3. The same crash on a queue that then receives no traffic: the sweep resolves the row once it is
   older than `commit_deadline`.
4. A lost lock: `L`'s backend is terminated (`pg_terminate_backend`) while `D` commits slowly.
   Another task takes the lock, leaves the young pending row unresolved and answers the producer's
   resend with 503; once the first commit lands, the resend is answered 409. No duplicate.
5. A snapshot expired by version inside a pending row's range: the row is reported as unknowable,
   not deleted.
6. Compactor expiry with a pending row present: no snapshot newer than its `from_snapshot_id` is
   expired.
7. A DuckLake commit that fails with a known outcome: the pending row is deleted and the batch can
   be resent.
8. A DuckLake commit that fails with an unknown outcome: 503, the files are kept, and the resend
   is answered according to whether the commit landed.
9. A commit that conflicts with a concurrent delete: the retry sets the same token, and recovery
   after a crash finds it.
10. A resend that races a commit on another instance, in a bucket with other producers: the resend
    gets 409, the other batches are written again by the server and commit, and their clients see
    200.
11. A bucket holding a resent id below the stored one and a new id above it, for one producer: the
    resend gets 409 and the new batch commits after the resubmission.
12. A resend of a batch still in progress on the same instance: 503, never 409, on sequenced and
    non-sequenced queues; if the original then fails, the resend commits.
13. A lock held by another connection beyond `lock_timeout_ms`: 503, nothing registered.
14. The sequence endpoint while a pending row is unresolved: 503; after it is resolved, the
    committed id.
15. A sequenced queue whose name contains a single quote is rejected at definition; the escaping
    is tested on its own.
16. End to end over HTTP and Flight against Testcontainers Postgres: 409 and `ALREADY_EXISTS`, 503
    and `UNAVAILABLE`.

## To verify before implementing

1. Within one DuckDB transaction, `postgres_execute` keeps using the same Postgres backend until
   `COMMIT`, so `pg_advisory_xact_lock` is held for the whole transaction, and `SET LOCAL` applies
   to the statements that follow it. If it does not, use a dedicated JDBC connection
   (`org.postgresql:postgresql`) holding a session-level lock instead.
2. Advisory locks can be taken in the transactions the `postgres` extension opens, including
   read-only ones.
3. `lock_timeout` applies to waits on advisory locks, so a blocked `pg_advisory_xact_lock` raises
   an error rather than waiting forever.
4. The `postgres` extension does not close or recycle a pooled connection that has an open
   transaction, so `L` keeps its backend for the lock's lifetime.
5. Snapshot ids in `ducklake_snapshots` are consecutive, which query 2 of *Resolving a pending row*
   relies on.

A test against Testcontainers Postgres with two threads on the same queue settles 1 to 4.

The snapshot id written to `producer_sequence.snapshot_id` is looked up by token after the commit,
not taken from `ducklake_last_committed_snapshot`, which is per catalog rather than per connection
and so can report another queue's commit.

## Option B: commit condition in the patched DuckLake extension

To be weighed against option A before implementation.

### Why it is worth reconsidering

Option A grew large mainly because its Postgres advisory lock is not a fence: the lock and the
DuckLake commit live on different connections, so a lost lock needs the pending table, the commit
deadline, the recovery sweep and the limit on snapshot expiry. A condition checked **inside
DuckLake's own commit**, in the same metadata transaction that inserts the snapshot, is a fence by
construction, and none of that machinery is needed.

The usual objection, maintaining a fork of the extension, mostly does not apply here. Every image
that loads DuckLake (runtime, otel-collector, compactor) already bakes in a patched build,
`v1.5.6-dazzleduck.5`, built from `dazzleduck-web/ducklake` branch `backport/v1.5.6-dazzleduck`; see
`dazzleduck-sql-ducklake-compactor/DUCKLAKE_PATCH.md`. Option B adds one more patch to a patch set
that is already built, published, pinned and rebased on every `duckdb.version` change.

### API

Two table functions, modelled on `ducklake_set_commit_message`:

```sql
-- per producer in the bucket, before COMMIT; held in memory on the transaction
CALL ducklake_set_commit_condition('lake', 'QUEUE/PRODUCER', 42);
CALL ducklake_add_data_files('lake', 'logs', 's3://bucket/f1.parquet', ...);
COMMIT;   -- fails, without retrying, if the stored value for any key is at or above its proposed one

-- read the stored values (pre-write check, startup, sequence endpoint)
SELECT * FROM ducklake_commit_guard('lake', key => 'QUEUE/PRODUCER');
-- guard_key VARCHAR, guard_value BIGINT, snapshot_id BIGINT, updated_at TIMESTAMPTZ
```

| Parameter | Type | Meaning |
|---|---|---|
| `catalog` | `VARCHAR` | The DuckLake catalog the condition applies to |
| `guard_key` | `VARCHAR` | The row in the guard table; here `queue/producer_id` |
| `guard_value` | `BIGINT` | The proposed value: the producer's highest batch id in the bucket |

The commit fails if any stored value is at or above its proposed value. Because the per-batch
check before the write and the classification in *Two checks, and what is excluded* still run,
the condition is the final fence, not the first line of checking.

The guard rows live in a table of the metadata database, outside the DuckLake specification:

```sql
CREATE TABLE dd_commit_guard (
    guard_key    VARCHAR PRIMARY KEY,
    guard_value  BIGINT,
    snapshot_id  BIGINT,
    updated_at   TIMESTAMPTZ
);
```

### How it works in the extension

The commit loop is `DuckLakeTransactionState::Commit` (`src/storage/ducklake_transaction_state.cpp`,
about line 1846 on `backport/v1.5.6-dazzleduck`). Each attempt computes the next snapshot id, then
builds one SQL batch (`InsertSnapshotSql` plus the changes plus `WriteSnapshotChanges`) and runs it
in a single metadata transaction. Every commit inserts its snapshot into `ducklake_snapshot`, whose
`snapshot_id` is the primary key, so two commits that start from the same snapshot collide and the
loser retries from the new one. That collision serializes all commits to a catalog today.

The patch adds, in each attempt including the first:

1. **Check**, inside the window where `can_retry` is false (the same window that holds
   `CheckForConflicts`, so an error raised there is final and never retried): read the guard rows
   for the transaction's keys in the metadata transaction, and fail with an error naming each
   failing key, its stored value and its proposed value.
2. **Write**: append a `DELETE` and an `INSERT` of the guard rows, with `{SNAPSHOT_ID}`, to the
   commit batch, so they commit atomically with the snapshot. Plain `DELETE` and `INSERT` avoid
   `ON CONFLICT`, which DuckLake's metadata SQL does not use anywhere and whose dialect differs
   between backends.

If a competing commit lands between the check and the snapshot insert, the insert hits the primary
key, the attempt retries, and the check runs again against the new state. A stale value therefore
never commits, and the guard row and the files are registered or not together.

The patch also makes a transaction whose only change is a condition count as a change, clears the
conditions on rollback, and creates `dd_commit_guard` on first use (`CREATE TABLE IF NOT EXISTS`).
The server-side commit paths present on the branch (`ducklake_server_side_commit.cpp`,
`ducklake_staged_commit.cpp`) skip this loop; phase 1 rejects `ducklake_set_commit_condition` on a
catalog that uses them.

### What option B removes from option A

| Option A part | Under option B |
|---|---|
| Advisory lock, connection `L`, lock timeout, lock key and its escaping | Not needed: the snapshot primary key serializes commits |
| `producer_sequence_pending`, token in `commit_extra_info` | Not needed: the guard row commits with the snapshot |
| Recovery, the sweep, `commit_deadline`, unresolved and unknowable rows | Not needed: there is no gap between the commit and the record |
| *The lock is not a fence* | Does not arise |
| Compactor limit on snapshot expiry | Not needed |
| A DuckLake commit with an unknown outcome | The guard row is the answer: the resend is answered 409 if the commit landed, and commits otherwise |
| Lock and pending-row resolution in the sequence endpoint | A plain read of `ducklake_commit_guard` |
| Postgres-only restriction | Works with any metadata backend the client-side commit loop supports |

What stays the same: rule 3 and the response contract, `BatchAlreadyCommitted` and
`OutOfSequenceBatch`, the check before the write (reading `ducklake_commit_guard`), the per-batch
classification and server-side resubmission, the in-memory records, the client changes, retention
(a cleanup function deletes guard rows older than `retention`) and the sequence endpoint.

### Costs and risks

- **Patch maintenance.** About 250 lines of C++ in the extension plus about 250 lines of tests. The
  commit loop is also where other carried patches work (conflict checks), and it changes in most
  upstream releases, so each `duckdb.version` bump may need a conflict resolved in it. Keeping the
  hook to one call in the loop, with the logic in its own file, keeps that small.
- **Every writer must run the patched build.** A stock DuckLake writer ignores conditions. This is
  already a requirement of the existing patch set for the runtime, otel-collector and compactor.
  Stock readers are unaffected: they ignore `dd_commit_guard`.
- **A table outside the DuckLake specification** in the metadata database. The `dd_` prefix avoids
  a clash with tables upstream might add.
- **Upstream.** "Commit preconditions" for exactly-once sinks is a general need (Iceberg's Flink
  sink records its checkpoint id in snapshot properties for the same reason). A small upstream pull
  request may be accepted, which would remove the patch.

### To verify for option B

1. On Postgres metadata, under `READ COMMITTED`, two connections committing the same key from the
   same snapshot: the second fails on the snapshot primary key and retries, rather than blocking
   and then succeeding.
2. The guard read in step 1 sees the latest committed guard rows within the attempt's metadata
   transaction, on Postgres, SQLite and DuckDB-file metadata.
3. When a condition fails, DuckLake's cleanup of a failed commit (`CleanupFiles`) does not delete the
   files passed to `ducklake_add_data_files`; dazzleduck deletes them itself, as for
   `FilesNotRegisteredException`.
4. Whether any deployment uses a server-side commit path, which phase 1 does not support.

### Comparison

| | Option A (no extension change) | Option B (extension patch) |
|---|---|---|
| Duplicate prevention | Yes, with a commit deadline after a lost lock | Yes, fenced by the snapshot primary key |
| Extension change | None | One more patch in the existing patch set |
| Java production code | About 750 lines | About 400 lines |
| C++ code | None | About 250 lines |
| Tests | About 500 lines | About 300 Java + 250 C++ |
| Moving parts | Lock, pending table, sweep, deadline, expiry limit | Guard table and two functions |
| Metadata backends | Postgres only | Any using the client-side commit loop |
| Ongoing cost | None outside this repository | Rebasing the patch on each DuckDB bump |

Because the images already carry a patched DuckLake, option B's main cost, maintaining a fork, is
largely sunk, and option B is smaller and strictly stronger. Option A remains the choice if the
patch set should shrink rather than grow, or if a deployment must run the stock extension.

## Open questions

1. Should the sequence tables live in the DuckLake metadata database (no new connection settings)
   or in a separate database (no extra objects in the catalog's database)?
2. Is sequencing needed for SQLite or DuckDB-file metadata, with a JVM lock?
3. Should the server refuse a second in-flight batch with a different id from the same producer on
   one instance, to catch clients that break rule 3 early?
4. Option A or option B? To be decided before implementation, after the checks under *To verify
   for option B*.

## Estimate

Option A. For option B, see its *Comparison*.

| Part | Lines |
|---|---|
| Lock, both checks, pending row, commit deadline and recovery in the commit path; configuration | 300 |
| Server-side resubmission of a bucket's remaining batches | 80 |
| Recovery sweep | 50 |
| Committed and in-progress records in `BulkIngestQueue`; per-batch ids in `IngestionResult` | 60 |
| `BatchAlreadyCommitted` (409, `ALREADY_EXISTS`); `OutOfSequenceBatch` and unknown commits as 503; stats | 60 |
| Clients: producer and batch ids, one batch in flight, the three outcomes | 100 |
| Sequence endpoint, housekeeping and the compactor's expiry limit | 100 |
| Tests | 500 |
