# Runbook

Operational procedures for running, monitoring, and troubleshooting the
pipeline.

## Image notes

Two image-registry changes are baked into `docker-compose.yml` as of this
writing — both are upstream registry moves, not something specific to this
project, but worth knowing if a future pull fails the same way:

- **`connect`** uses `quay.io/debezium/connect:3.1`, not Docker Hub. Since
  Debezium 3.0, all Debezium images (Connect, Kafka, Zookeeper, the UI) are
  published only to `quay.io/debezium/*` — Docker Hub keeps old 2.x/1.x tags
  but gets no new ones. `debezium/postgres`, by contrast, is still published
  to Docker Hub as of this writing, so that one stays as-is. If a `quay.io`
  pull ever fails, check `quay.io/debezium/connect` directly for the current
  tag list.
- **`spark`** uses `apache/spark:3.5.1-python3`, the official Apache Spark
  image, not Bitnami. Bitnami moved most of their catalog (including Spark)
  behind a paid "Bitnami Secure Images" subscription in 2026. If a future
  Apache Spark patch version disappears the same way, check
  `https://hub.docker.com/r/apache/spark/tags` for a current tag and update
  both `docker-compose.yml` and the Spark version in
  `scripts/submit_stream.sh`'s `--packages` coordinates to match.

## Standard startup sequence

```bash
make up                    # start all containers
# wait ~20-30s for Kafka Connect to finish booting
make register-connector    # register Debezium
make connector-status      # confirm "state": "RUNNING"
make stream                # start the Spark job (foreground)
```

Then, in a second terminal:
```bash
make simulate              # generate changes
make inspect               # view resulting SCD2 history
```

## Verifying each stage independently

If something isn't working, check the stages in order — the failure is almost
always at the first stage that looks wrong.

### Stage 1: Is Postgres emitting WAL changes?
```bash
docker compose exec postgres psql -U postgres -d inventory_db \
  -c "SELECT * FROM pg_replication_slots;"
```
You should see a slot created by Debezium with `active = t`. If `wal_level` is
wrong:
```bash
docker compose exec postgres psql -U postgres -d inventory_db -c "SHOW wal_level;"
# must return "logical"
```

### Stage 2: Is the connector running?
```bash
make connector-status
# Look for connector state RUNNING and task[0] state RUNNING.
```
Common failure: connector registered before Postgres was healthy. Delete and
re-register:
```bash
curl -X DELETE http://localhost:8083/connectors/inventory-connector
make register-connector
```

### Stage 3: Are change events landing in Kafka?
```bash
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic dbserver1.inventory.customers \
  --from-beginning --max-messages 5
```
You should see JSON envelopes. If the topic is empty after `make simulate`,
the connector isn't capturing — go back to Stage 2.

### Stage 4: Is the Spark job consuming?
The streaming job logs one line per batch, e.g.
`Batch 3: 6 raw Kafka records` followed by `SCD2 merge applied.` If batches are
always empty but events exist in Kafka, check that `KAFKA_TOPIC` and
`KAFKA_BOOTSTRAP_SERVERS` in the `spark` service environment match the topic
name and the broker's *internal* listener (`kafka:29092`, not `localhost:9092`,
from inside the container network).

## Troubleshooting reference

| Symptom | Likely cause | Fix |
|---------|--------------|-----|
| Connector stuck `FAILED` | Postgres not ready at registration | Delete + re-register connector |
| `wal_level` is `replica` | Postgres started without logical flags | Confirm the `command:` overrides in compose are applied; recreate the container |
| Kafka topic empty after changes | Connector not capturing, or wrong `table.include.list` | Check connector status and config |
| Spark batches always empty | Wrong bootstrap listener or topic name | Use `kafka:29092` inside the network; verify topic name |
| Spark job can't find Delta/Kafka classes | `--packages` not passed | Run via `scripts/submit_stream.sh` / `make stream`, not a bare `spark-submit` |
| Duplicate open versions for one key | Reprocessing without checkpoint, or merge condition bug | Confirm `checkpointLocation` is set and persistent; check `is_current` filter in merge |
| `inspect` shows no table | Stream hasn't created the dimension yet | Ensure `make stream` ran at least one trigger before inspecting |

## Resetting state

To reprocess from scratch (clears checkpoint and dimension so the snapshot +
changes are re-read from Kafka offset 0):
```bash
docker compose exec spark rm -rf /data/checkpoints /data/delta
# restart the stream
make stream
```

To wipe absolutely everything including Kafka offsets and Postgres data:
```bash
docker compose down -v
make up
```