# Architecture & Design Decisions

## 1. Data flow, end to end

1. **Change happens in Postgres.** An application (here, `sql/02_simulate_changes.sql`)
   runs an `INSERT`, `UPDATE`, or `DELETE` on `inventory.customers`. Postgres
   writes the change to its write-ahead log (WAL).

2. **Debezium captures it.** The Debezium Postgres connector reads the WAL via
   logical replication (`pgoutput` plugin) and emits a JSON *change event* to a
   Kafka topic named `dbserver1.inventory.customers` (`<topic.prefix>.<schema>.<table>`).
   Each event is a Debezium *envelope* containing `before`, `after`, `op`, and
   `source` metadata.

3. **Kafka durably stores it.** The topic is the system of record for the
   stream. Because offsets are durable, the downstream consumer can be stopped,
   restarted, or rewound without losing changes.

4. **Spark consumes a micro-batch.** The Structured Streaming query reads new
   Kafka records on each trigger. Inside `foreachBatch`, the batch is:
   - **parsed** (`schemas.parse_debezium`) from the Debezium envelope into a
     flat, typed change DataFrame;
   - **deduplicated** (`schemas.deduplicate_changes`) so that if a key changed
     multiple times within one batch, only the latest state (by log sequence
     number) is applied;
   - **merged** (`scd2.merge_scd2`) into the Delta dimension.

5. **Delta stores versioned history.** The dimension table keeps every version
   of every row, with validity windows.

## 2. Why log-based CDC (and `REPLICA IDENTITY FULL`)

Two ways exist to detect changes in a source database:

- **Query-based** (poll a `updated_at` column on a schedule): simple, but adds
  load to the source, misses deletes, and misses intermediate states between
  polls.
- **Log-based** (read the WAL): captures *every* committed change including
  deletes, in commit order, with negligible load on the source. This is what
  Debezium does and why it's the industry default for CDC.

`ALTER TABLE ... REPLICA IDENTITY FULL` is set on the source table so that
`UPDATE` and `DELETE` events carry the full *before* image of the row, not just
the primary key. Without it, a delete event wouldn't tell us the row's last
known column values, and we couldn't recover the key reliably for the SCD2
close operation.

## 3. The SCD Type 2 merge: close-then-insert

A Type 2 dimension preserves history: when a tracked attribute changes, the
existing row is *closed* (its `valid_to` is set and `is_current` flips to
false) and a *new* row is opened with the new values. The table grain is
`(customer_id, valid_from)`.

A single Delta `MERGE` statement cannot both update an existing matched row and
insert a brand-new row *for the same source record* — so SCD2 is implemented as
two passes (this is the approach in Databricks' own SCD2 documentation):

- **Phase 1 — close.** Match each incoming change to the currently-open row for
  that key. If the row is being deleted, or any *tracked* column actually
  differs, set `is_current = false`, stamp `valid_to` with the change's source
  commit time, and (for deletes) set `is_deleted = true`.
- **Phase 2 — insert.** For non-delete changes whose key now has no open row,
  insert a new open version (`is_current = true`, `valid_to = null`).

Only the columns in `TRACKED_COLUMNS` trigger a new version. This prevents
spurious versioning when an event arrives that didn't actually change a
business attribute (e.g. a metadata-only update). This is verified by
`test_no_op_update_does_not_create_new_version`.

### Why `valid_from` comes from the source commit time

History is stamped using `source.ts_ms` (when the change committed in Postgres),
not when Spark processed it. This keeps the dimension's validity windows
faithful to the source system's timeline even if the pipeline lags or
backfills.

## 4. Intra-batch deduplication

Within one micro-batch, the same key can appear several times (two quick
updates, or an update followed by a delete). Applying them naively would create
incorrect intermediate versions. `deduplicate_changes` keeps only the latest
event per key, ordered by `lsn` (Postgres log sequence number, monotonic per
transaction) with `source_ts_ms` as a tiebreaker. The full transition history
*across* batches is still preserved — dedup only collapses redundant events
*within* a single batch.

## 5. Exactly-once-ish semantics

Two mechanisms combine:

- **Checkpointing.** The streaming query's `checkpointLocation` records which
  Kafka offsets have been processed. On restart, Spark resumes from the last
  committed offset, so no change is skipped.
- **Idempotent merge.** If a batch is re-processed after a failure (offsets
  committed to the checkpoint but the merge partially applied), the SCD2 merge
  conditions are no-ops for changes already reflected in the dimension: the
  close phase only closes rows whose tracked columns differ, and the insert
  phase only inserts where no open row exists. Re-running the same batch
  therefore converges to the same state.

This gives effectively-once results for the dimension even though Kafka itself
is at-least-once.

## 6. Why the SCD2 merge is tested via a reference implementation

The production merge (`scd2.merge_scd2`) calls Delta Lake's `DeltaTable.merge`,
which requires the Delta runtime. To keep unit tests fast and free of that
dependency, `tests/test_scd2.py` validates the *semantics* with a plain-DataFrame
reimplementation (`apply_scd2_reference`) that uses the exact same close/insert
conditions (`TRACKED_COLUMNS`, the delete handling, the validity-window logic).

The pure projection function used by both paths (`to_scd2_inserts`) *is* the
production function and is tested directly. So the parts that differ between the
reference and production are only the Delta MERGE mechanics, not the business
rules — the business rules are tested against shared code.

## 7. Configuration

All environment-specific settings (`config.py`) are environment variables with
defaults matching the docker-compose stack: Kafka bootstrap servers, topic
name, checkpoint and Delta table paths, starting offsets, batch size, and
trigger interval. Nothing environment-specific is hardcoded in the logic.

## 8. A real bug this design caught: the envelope has no `payload` wrapper

The Debezium documentation describes the change-event envelope as nested
under a `payload` key, which is correct when
`key.converter.schemas.enable=true` / `value.converter.schemas.enable=true`
(those settings embed a Kafka Connect schema alongside the data, and
`payload` is where the actual data sits next to that schema). Our connector
config sets both to `false` — a common choice for a JSON-only setup with no
schema registry — and in that mode Debezium emits the envelope fields
(`before`, `after`, `op`, `source`, `ts_ms`) directly at the JSON root, with
no wrapper at all.

`schemas.py` was originally written against the wrapped-envelope assumption.
The mismatch was caught the first time the pipeline ran against a real
connector: every parsed row came back null and was filtered out by the
`customer_id IS NOT NULL` check, so deduplicated batches were silently empty
even though Kafka records were arriving. `tests/test_schemas.py` includes a
regression test (`test_parse_real_captured_snapshot_message`) pinned to an
actual message captured via `kafka-console-consumer` against the live
connector, specifically to catch this class of drift before it reaches a
running stream again.
