"""
CDC poller: polls the Postgres logical replication slot (wal2json output,
same underlying mechanism Debezium uses) and publishes each captured change
into a Redis Stream per table -- our message-broker layer standing in for
Kafka (Redis Streams has real partitioned-log semantics: ordered entries,
consumer groups, ack/pending tracking, lag introspection via XLEN/XPENDING).

This is a polling-based capture loop (simpler than implementing the full
streaming replication wire protocol). The trade-off: latency floor =
poll interval, vs. true push-based streaming. Documented honestly in README.
"""
import psycopg2
import redis
import json
import time
import sys

PG_DSN = "host=localhost dbname=cdc_source user=cdc_user password=cdc_pass"
SLOT_NAME = "cdc_slot"
POLL_INTERVAL_SEC = 0.05  # 50ms poll loop
STREAM_PREFIX = "cdc:"  # cdc:customers, cdc:orders, cdc:payments, cdc:shipments

PK_COLUMNS = {
    "customers": "customer_id",
    "orders": "order_id",
    "payments": "payment_id",
    "shipments": "shipment_id",
}


def get_pk_value(table, columnnames, columnvalues):
    pk_col = PK_COLUMNS.get(table)
    if pk_col and pk_col in columnnames:
        return columnvalues[columnnames.index(pk_col)]
    return None


def main():
    pg_conn = psycopg2.connect(PG_DSN)
    pg_conn.autocommit = True
    r = redis.Redis(host="localhost", port=6379, decode_responses=True)

    print(f"CDC poller started. Polling slot '{SLOT_NAME}' every {POLL_INTERVAL_SEC*1000:.0f}ms...")
    sys.stdout.flush()

    total_events = 0
    start_time = time.time()

    try:
        while True:
            with pg_conn.cursor() as cur:
                cur.execute(
                    "SELECT data FROM pg_logical_slot_get_changes(%s, NULL, NULL, "
                    "'include-timestamp', 'true', 'include-lsn', 'true')",
                    (SLOT_NAME,)
                )
                rows = cur.fetchall()

            captured_at = time.time()

            for (raw_json,) in rows:
                payload = json.loads(raw_json)
                commit_ts = payload.get("timestamp")
                for change in payload.get("change", []):
                    table = change["table"]
                    kind = change["kind"]  # insert / update / delete
                    colnames = change.get("columnnames", [])
                    colvals = change.get("columnvalues", [])
                    pk_val = get_pk_value(table, colnames, colvals)

                    first_name_idx = colnames.index("first_name") if "first_name" in colnames else None
                    is_v2 = (
                        table == "customers"
                        and first_name_idx is not None
                        and colvals[first_name_idx] not in (None, "")
                    )
                    event = {
                        "table": table,
                        "kind": kind,
                        "pk": pk_val,
                        "columns": json.dumps(dict(zip(colnames, [str(v) for v in colvals]))),
                        "commit_ts": commit_ts,
                        "captured_at": captured_at,
                        "schema_version": "v2" if is_v2 else "v1",
                    }

                    stream_key = f"{STREAM_PREFIX}{table}"
                    r.xadd(stream_key, event)
                    total_events += 1

            if total_events > 0 and total_events % 1000 == 0:
                elapsed = time.time() - start_time
                print(f"  ...{total_events} events published ({total_events/elapsed:.0f} events/sec)")
                sys.stdout.flush()

            time.sleep(POLL_INTERVAL_SEC)

    except KeyboardInterrupt:
        elapsed = time.time() - start_time
        print(f"\nStopped. Published {total_events} events in {elapsed:.2f}s ({total_events/elapsed:.1f} events/sec avg)")


if __name__ == "__main__":
    main()
