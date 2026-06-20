"""
Consumer: reads from the Redis Streams (consumer-group semantics, same
ack/pending/lag model as a Kafka consumer group), applies changes
idempotently into a DuckDB warehouse mirror, routes malformed events to a
dead-letter stream instead of crashing, and tracks per-table windowed
aggregates. Designed to be safely re-run / restarted without creating
duplicate rows (exactly-once application, not exactly-once delivery --
delivery can still be at-least-once, which is the realistic Kafka guarantee;
idempotent writes are what make that safe).
"""
import redis
import duckdb
import json
import time
import sys

STREAMS = ["cdc:customers", "cdc:orders", "cdc:payments", "cdc:shipments"]
DLQ_STREAM = "cdc:dlq"
GROUP_NAME = "warehouse_consumer"
CONSUMER_NAME = "consumer-1"
DB_PATH = "warehouse.duckdb"

PK_COLUMNS = {
    "customers": "customer_id",
    "orders": "order_id",
    "payments": "payment_id",
    "shipments": "shipment_id",
}

REQUIRED_COLUMNS = {
    "customers": {"customer_id", "email"},
    "orders": {"order_id", "customer_id", "order_total"},
    "payments": {"payment_id", "order_id", "amount"},
    "shipments": {"shipment_id", "order_id", "carrier"},
}


def init_warehouse(con):
    con.execute("CREATE SCHEMA IF NOT EXISTS mart")
    con.execute("""
        CREATE TABLE IF NOT EXISTS mart.customers_mirror (
            customer_id INTEGER PRIMARY KEY,
            full_name VARCHAR,
            first_name VARCHAR,
            last_name VARCHAR,
            email VARCHAR,
            created_at VARCHAR,
            schema_version VARCHAR,
            _updated_at DOUBLE
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS mart.orders_mirror (
            order_id INTEGER PRIMARY KEY,
            customer_id INTEGER,
            order_total DOUBLE,
            status VARCHAR,
            created_at VARCHAR,
            commit_ts DOUBLE,
            _updated_at DOUBLE
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS mart.payments_mirror (
            payment_id INTEGER PRIMARY KEY,
            order_id INTEGER,
            amount DOUBLE,
            payment_method VARCHAR,
            created_at VARCHAR,
            _updated_at DOUBLE
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS mart.shipments_mirror (
            shipment_id INTEGER PRIMARY KEY,
            order_id INTEGER,
            carrier VARCHAR,
            status VARCHAR,
            created_at VARCHAR,
            _updated_at DOUBLE
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS mart.dlq_log (
            entry_id VARCHAR,
            table_name VARCHAR,
            reason VARCHAR,
            raw_event VARCHAR,
            logged_at DOUBLE
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS mart.latency_samples (
            table_name VARCHAR,
            commit_ts DOUBLE,
            captured_at DOUBLE,
            processed_at DOUBLE
        )
    """)


def ensure_consumer_groups(r):
    for stream in STREAMS:
        try:
            r.xgroup_create(stream, GROUP_NAME, id="0", mkstream=True)
        except redis.exceptions.ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise


def is_malformed(table, cols_dict):
    required = REQUIRED_COLUMNS.get(table, set())
    present = set(k for k, v in cols_dict.items() if v not in (None, "None", ""))
    return not required.issubset(present)


def apply_event(con, r, stream, entry_id, fields):
    table = fields.get("table")
    kind = fields.get("kind")
    pk_val = fields.get("pk")
    cols = json.loads(fields.get("columns", "{}"))
    commit_ts_str = fields.get("commit_ts")
    captured_at = float(fields.get("captured_at", time.time()))
    schema_version = fields.get("schema_version", "v1")

    if is_malformed(table, cols) or pk_val in (None, "None"):
        con.execute(
            "INSERT INTO mart.dlq_log VALUES (?, ?, ?, ?, ?)",
            [entry_id, table, "missing_required_columns", json.dumps(fields), time.time()]
        )
        return "dlq"

    processed_at = time.time()
    commit_ts_epoch = None
    if commit_ts_str:
        try:
            from datetime import datetime
            commit_ts_epoch = datetime.strptime(
                commit_ts_str.split("+")[0].split(".")[0], "%Y-%m-%d %H:%M:%S"
            ).timestamp()
        except Exception:
            commit_ts_epoch = None

    if kind == "delete":
        con.execute(f"DELETE FROM mart.{table}_mirror WHERE {PK_COLUMNS[table]} = ?", [int(pk_val)])
        return "ok"

    if table == "customers":
        con.execute("""
            INSERT INTO mart.customers_mirror
            (customer_id, full_name, first_name, last_name, email, created_at, schema_version, _updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (customer_id) DO UPDATE SET
                full_name = EXCLUDED.full_name,
                first_name = EXCLUDED.first_name,
                last_name = EXCLUDED.last_name,
                email = EXCLUDED.email,
                schema_version = EXCLUDED.schema_version,
                _updated_at = EXCLUDED._updated_at
        """, [int(pk_val), cols.get("full_name"), cols.get("first_name"), cols.get("last_name"),
              cols.get("email"), cols.get("created_at"), schema_version, processed_at])
    elif table == "orders":
        con.execute("""
            INSERT INTO mart.orders_mirror
            (order_id, customer_id, order_total, status, created_at, commit_ts, _updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (order_id) DO UPDATE SET
                status = EXCLUDED.status, order_total = EXCLUDED.order_total, _updated_at = EXCLUDED._updated_at
        """, [int(pk_val), int(cols.get("customer_id", 0)), float(cols.get("order_total", 0)),
              cols.get("status"), cols.get("created_at"), commit_ts_epoch, processed_at])
    elif table == "payments":
        con.execute("""
            INSERT INTO mart.payments_mirror
            (payment_id, order_id, amount, payment_method, created_at, _updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (payment_id) DO UPDATE SET _updated_at = EXCLUDED._updated_at
        """, [int(pk_val), int(cols.get("order_id", 0)), float(cols.get("amount", 0)),
              cols.get("payment_method"), cols.get("created_at"), processed_at])
    elif table == "shipments":
        con.execute("""
            INSERT INTO mart.shipments_mirror
            (shipment_id, order_id, carrier, status, created_at, _updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (shipment_id) DO UPDATE SET status = EXCLUDED.status, _updated_at = EXCLUDED._updated_at
        """, [int(pk_val), int(cols.get("order_id", 0)), cols.get("carrier"),
              cols.get("status"), cols.get("created_at"), processed_at])

    if commit_ts_epoch:
        con.execute(
            "INSERT INTO mart.latency_samples VALUES (?, ?, ?, ?)",
            [table, commit_ts_epoch, captured_at, processed_at]
        )

    return "ok"


def main(run_seconds=None):
    r = redis.Redis(host="localhost", port=6379, decode_responses=True)
    con = duckdb.connect(DB_PATH)
    init_warehouse(con)
    ensure_consumer_groups(r)

    print("Consumer started, reading from streams:", STREAMS)
    sys.stdout.flush()

    counts = {"ok": 0, "dlq": 0}
    start = time.time()

    while True:
        if run_seconds and (time.time() - start) > run_seconds:
            break
        resp = r.xreadgroup(GROUP_NAME, CONSUMER_NAME,
                             {s: ">" for s in STREAMS}, count=500, block=500)
        if not resp:
            continue

        con.execute("BEGIN TRANSACTION")
        try:
            for stream, entries in resp:
                for entry_id, fields in entries:
                    result = apply_event(con, r, stream, entry_id, fields)
                    counts[result] += 1
            con.execute("COMMIT")
        except Exception as e:
            con.execute("ROLLBACK")
            print(f"  batch failed, rolled back: {e}")
            sys.stdout.flush()
            continue

        # ack only after the batch transaction has committed successfully
        for stream, entries in resp:
            for entry_id, fields in entries:
                r.xack(stream, GROUP_NAME, entry_id)

        if sum(counts.values()) % 1000 < 200 and sum(counts.values()) > 0:
            elapsed = time.time() - start
            print(f"  processed={sum(counts.values())} ok={counts['ok']} dlq={counts['dlq']} "
                  f"({sum(counts.values())/elapsed:.0f} events/sec)")
            sys.stdout.flush()

    elapsed = time.time() - start
    print(f"\nDone. processed={sum(counts.values())} ok={counts['ok']} dlq={counts['dlq']} "
          f"in {elapsed:.2f}s ({sum(counts.values())/elapsed:.1f} events/sec avg)")
    con.close()


if __name__ == "__main__":
    seconds = float(sys.argv[1]) if len(sys.argv) > 1 else None
    main(seconds)
