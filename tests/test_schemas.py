"""
test_schemas.py

Tests the Debezium envelope parsing and intra-batch deduplication, using
hand-crafted JSON envelopes that match what Debezium actually emits for
Postgres insert/update/delete events.
"""

import json

from pyspark.sql import Row
from pyspark.sql.types import BinaryType, StructField, StructType, TimestampType

from cdc_pipeline.schemas import deduplicate_changes, parse_debezium

# Schema matching the relevant subset of a Kafka source batch DataFrame
_KAFKA_SCHEMA = StructType([
    StructField("value", BinaryType()),
    StructField("timestamp", TimestampType()),
])


def _envelope(op, before=None, after=None, lsn=1, ts_ms=1700000000000):
    """
    Build a minimal Debezium envelope JSON string. Flat shape (no "payload"
    wrapper) — this matches what Debezium 3.x actually emits when
    key/value converter schemas.enable=false, confirmed against a live
    connector's Kafka topic. The wrapper only appears when
    schemas.enable=true (which embeds a Connect schema alongside the data).
    """
    return json.dumps({
        "before": before,
        "after": after,
        "op": op,
        "ts_ms": ts_ms,
        "source": {"ts_ms": ts_ms, "lsn": lsn, "table": "customers", "db": "inventory"},
    })


def _row(cid, first="A", last="B", email="a@b.com", country="India", credit=1000.0, updated=1700000000000):
    return {
        "customer_id": cid, "first_name": first, "last_name": last,
        "email": email, "country": country, "credit_limit": credit,
        "updated_at": updated,
    }


def _kafka_df(spark, envelopes):
    """Wrap envelope strings in a DataFrame shaped like a Kafka source batch."""
    rows = [Row(value=e.encode("utf-8"), timestamp=None) for e in envelopes]
    return spark.createDataFrame(rows, schema=_KAFKA_SCHEMA)


def test_parse_insert_event(spark):
    env = _envelope("c", before=None, after=_row(1001, credit=5000.0))
    out = parse_debezium(_kafka_df(spark, [env])).collect()
    assert len(out) == 1
    assert out[0]["customer_id"] == 1001
    assert out[0]["op"] == "c"
    assert out[0]["is_delete"] is False
    assert out[0]["credit_limit"] == 5000.0


def test_parse_update_event_uses_after_image(spark):
    env = _envelope("u",
                    before=_row(1001, credit=5000.0),
                    after=_row(1001, credit=9000.0))
    out = parse_debezium(_kafka_df(spark, [env])).collect()
    assert out[0]["credit_limit"] == 9000.0  # after-image wins
    assert out[0]["is_delete"] is False


def test_parse_delete_event_recovers_key_from_before(spark):
    # Debezium delete: after is null, key must come from before-image
    env = _envelope("d", before=_row(1005, credit=2800.0), after=None)
    out = parse_debezium(_kafka_df(spark, [env])).collect()
    assert len(out) == 1
    assert out[0]["customer_id"] == 1005
    assert out[0]["is_delete"] is True


def test_unparseable_envelope_is_dropped(spark):
    out = parse_debezium(_kafka_df(spark, ["not valid json"])).collect()
    assert out == []


def test_deduplicate_keeps_latest_by_lsn(spark):
    # Two updates to the same key in one batch; higher LSN must win.
    envs = [
        _envelope("u", before=_row(1001, credit=5000.0), after=_row(1001, credit=6000.0), lsn=10),
        _envelope("u", before=_row(1001, credit=6000.0), after=_row(1001, credit=7000.0), lsn=20),
    ]
    changes = parse_debezium(_kafka_df(spark, envs))
    deduped = deduplicate_changes(changes).collect()
    assert len(deduped) == 1
    assert deduped[0]["credit_limit"] == 7000.0  # the lsn=20 version
    assert deduped[0]["lsn"] == 20


def test_deduplicate_preserves_distinct_keys(spark):
    envs = [
        _envelope("c", after=_row(1001), lsn=10),
        _envelope("c", after=_row(1002), lsn=11),
        _envelope("c", after=_row(1003), lsn=12),
    ]
    changes = parse_debezium(_kafka_df(spark, envs))
    deduped = deduplicate_changes(changes).collect()
    assert sorted(r["customer_id"] for r in deduped) == [1001, 1002, 1003]


def test_parse_real_captured_snapshot_message(spark):
    """
    Regression test pinned to an actual raw message captured from
    `kafka-console-consumer` against a live Debezium 3.1 connector
    (snapshot/read event for customer 1001). Guards against the parser
    silently drifting from the real envelope shape again, the way it did
    when this schema was first written against documentation alone instead
    of a live message.
    """
    real_message = (
        '{"before":null,"after":{"customer_id":1001,"first_name":"Aarav",'
        '"last_name":"Sharma","email":"aarav.sharma@example.com","country":'
        '"India","credit_limit":50000.0,"updated_at":1782573436646},'
        '"source":{"version":"3.1.3.Final","connector":"postgresql",'
        '"name":"dbserver1","ts_ms":1782573898391,"snapshot":"first",'
        '"db":"inventory_db","sequence":"[null,\\"27406600\\"]",'
        '"ts_us":1782573898391680,"ts_ns":1782573898391680000,'
        '"schema":"inventory","table":"customers","txId":750,'
        '"lsn":27406600,"xmin":null},"transaction":null,"op":"r",'
        '"ts_ms":1782573898439,"ts_us":1782573898439947,'
        '"ts_ns":1782573898439947590}'
    )
    out = parse_debezium(_kafka_df(spark, [real_message])).collect()
    assert len(out) == 1
    r = out[0]
    assert r["customer_id"] == 1001
    assert r["first_name"] == "Aarav"
    assert r["credit_limit"] == 50000.0
    assert r["lsn"] == 27406600
    assert r["op"] == "r"
    assert r["is_delete"] is False
