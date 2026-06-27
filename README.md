# CDC Streaming Pipeline — Debezium → Kafka → Spark → Delta (SCD2)

A production-shaped Change Data Capture pipeline. Row-level changes
(`INSERT` / `UPDATE` / `DELETE`) in a Postgres OLTP database are captured from
the write-ahead log by **Debezium**, streamed through **Kafka**, consumed by a
**Spark Structured Streaming** job, and merged into a **Delta Lake** dimension
table maintained as **Slowly Changing Dimension Type 2** (full version history).


```
┌──────────────┐   WAL    ┌──────────┐   topic    ┌───────────────────────┐   MERGE   ┌──────────────┐
│  PostgreSQL  │ ───────► │ Debezium │ ─────────► │ Spark Structured      │ ────────► │  Delta Lake  │
│  (inventory. │  logical │ (Kafka   │  Kafka     │ Streaming             │  SCD2     │  dim_customer│
│   customers) │  repl.   │ Connect) │            │ (parse→dedup→merge)   │           │  (versioned) │
└──────────────┘          └──────────┘            └───────────────────────┘           └──────────────┘
```

## Why each component

| Component | Role | Why this one |
|-----------|------|--------------|
| **PostgreSQL** | Source OLTP DB | Logical replication (`wal_level=logical`) exposes a CDC stream from the WAL |
| **Debezium** | Log-based CDC connector | Captures committed changes with before/after images; no polling, no load on source queries |
| **Kafka** | Durable event log | Decouples capture from processing; lets the stream be replayed from any offset |
| **Spark Structured Streaming** | Stream processor | `foreachBatch` lets each micro-batch run a Delta `MERGE` (batch logic on a stream) |
| **Delta Lake** | Versioned table format | ACID `MERGE` + time travel; the SCD2 close-then-insert pattern is a documented Delta use case |

## Repository layout

```
cdc-streaming-pipeline/
├── docker-compose.yml             # postgres + kafka + connect + spark
├── Makefile                       # operational shortcuts (make up / stream / simulate / inspect)
├── config/
│   └── debezium-connector.json    # Debezium Postgres connector registration
├── sql/
│   ├── 01_init_source_db.sql      # source schema + seed data (auto-loaded by postgres)
│   └── 02_simulate_changes.sql    # INSERT/UPDATE/DELETE script to drive the stream
├── src/cdc_pipeline/
│   ├── config.py                  # env-driven configuration
│   ├── schemas.py                 # Debezium envelope schema + parse/dedup logic
│   ├── scd2.py                    # SCD Type 2 merge logic (Delta MERGE)
│   └── stream.py                  # streaming entrypoint (Kafka source → foreachBatch sink)
├── scripts/
│   ├── submit_stream.sh           # spark-submit wrapper with package coordinates
│   └── inspect_dimension.py       # prints the SCD2 history
├── tests/
│   ├── test_schemas.py            # parsing + dedup tests
│   └── test_scd2.py               # SCD2 lifecycle tests
├── docs/
│   ├── ARCHITECTURE.md            # design decisions, data flow, semantics
│   └── RUNBOOK.md                 # operational procedures & troubleshooting
├── .github/workflows/ci.yml       # lint + test on push/PR
├── pyproject.toml
└── requirements.txt
```

## Prerequisites

- Docker + Docker Compose (for the full stack)
- Python 3.10+ and Java 17 (only needed to run the unit tests outside Docker)

## Quickstart

```bash
# 1. Start the stack (postgres, kafka, connect, spark)
make up

# 2. Register the Debezium connector (wait ~20s after `up` for Connect to be ready)
make register-connector
make connector-status        # should report "state": "RUNNING"

# 3. Start the streaming job (runs in the foreground; open a second terminal for step 4)
make stream

# 4. In another terminal: apply some changes to the source DB
make simulate

# 5. Give the stream a trigger interval or two to process, then inspect the result
make inspect
```

### What you'll see

After `make simulate` (which inserts customer 1006, updates 1001 twice,
relocates 1002, corrects 1003's email, and deletes 1005), `make inspect`
shows the full version history — e.g. customer 1001 ends up with three
versions (original credit limit, then two increases), each with its own
`valid_from` / `valid_to` window, and only the latest marked `is_current`.
Customer 1005 has its version closed and `is_deleted = true`, with history
preserved rather than physically removed.

## Running the tests (no Docker required)

```bash
pip install -r requirements.txt
make test       # or: PYTHONPATH=src pytest tests/ -v
```

The test suite validates the two parts of the logic that are easy to get
wrong, without needing a running stack:

- **`test_schemas.py`** — parsing real-shaped Debezium envelopes for insert,
  update, and delete events (including recovering a deleted row's key from the
  before-image), and intra-batch deduplication by log sequence number.
- **`test_scd2.py`** — the SCD2 lifecycle: insert creates one open version,
  update closes the old version and opens a new one, delete closes without
  opening a new version, and a no-op update creates no spurious version.

See `docs/ARCHITECTURE.md` for why the SCD2 merge is tested via a reference
reimplementation, and `docs/RUNBOOK.md` for operations and troubleshooting.

## Teardown

```bash
make down       # stops and removes containers; the named volume persists
docker compose down -v   # also removes the data volume
```
