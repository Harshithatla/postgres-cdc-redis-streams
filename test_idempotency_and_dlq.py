"""
Direct tests against apply_event() to prove:
1. Idempotency: replaying the same change event twice produces no duplicate row.
2. Dead-letter handling: a malformed event is routed to the DLQ, not the mirror table.
"""
import duckdb
import redis
import json
import time
import sys
sys.path.insert(0, ".")
from consumer import apply_event, init_warehouse

con = duckdb.connect("warehouse.duckdb")
r = redis.Redis(host="localhost", port=6379, decode_responses=True)
init_warehouse(con)

print("=== TEST 1: Idempotent write (simulate redelivery of the same event) ===")
before = con.execute("SELECT COUNT(*) FROM mart.orders_mirror WHERE order_id = 999999").fetchone()[0]
print(f"orders_mirror rows for order_id=999999 BEFORE: {before}")

fake_event = {
    "table": "orders",
    "kind": "insert",
    "pk": "999999",
    "columns": json.dumps({"order_id": "999999", "customer_id": "1", "order_total": "42.50", "status": "completed"}),
    "commit_ts": "2026-06-19 01:00:00",
    "captured_at": str(time.time()),
    "schema_version": "v1",
}

# Apply the SAME event THREE times -- simulating redelivery after a crash before ack
for i in range(3):
    result = apply_event(con, r, "cdc:orders", f"fake-{i}", fake_event)
    print(f"  apply attempt {i+1}: result={result}")

after = con.execute("SELECT COUNT(*) FROM mart.orders_mirror WHERE order_id = 999999").fetchone()[0]
print(f"orders_mirror rows for order_id=999999 AFTER 3x redelivery: {after}")
print(f"IDEMPOTENT: {'YES - exactly 1 row after 3 deliveries' if after == 1 else 'FAIL'}")

print("\n=== TEST 2: Dead-letter handling (malformed event) ===")
dlq_before = con.execute("SELECT COUNT(*) FROM mart.dlq_log").fetchone()[0]
mirror_before = con.execute("SELECT COUNT(*) FROM mart.orders_mirror").fetchone()[0]

malformed_event = {
    "table": "orders",
    "kind": "insert",
    "pk": "888888",
    "columns": json.dumps({"order_id": "888888"}),  # missing required customer_id, order_total
    "commit_ts": "2026-06-19 01:00:00",
    "captured_at": str(time.time()),
    "schema_version": "v1",
}
result = apply_event(con, r, "cdc:orders", "fake-malformed-1", malformed_event)
print(f"  apply malformed event: result={result}")

dlq_after = con.execute("SELECT COUNT(*) FROM mart.dlq_log").fetchone()[0]
mirror_after = con.execute("SELECT COUNT(*) FROM mart.orders_mirror").fetchone()[0]
print(f"dlq_log rows: {dlq_before} -> {dlq_after}")
print(f"orders_mirror rows: {mirror_before} -> {mirror_after} (should be unchanged)")
print(f"DLQ ROUTED CORRECTLY: {'YES' if dlq_after == dlq_before + 1 and mirror_after == mirror_before else 'FAIL'}")

con.close()
