"""Samples Redis consumer-group lag every 0.5s and logs it, to capture
the in-flight backpressure/drain curve during a load burst."""
import redis
import time
import json
import sys

r = redis.Redis(host="localhost", port=6379, decode_responses=True)
STREAMS = ["cdc:customers", "cdc:orders", "cdc:payments", "cdc:shipments"]
GROUP = "warehouse_consumer"

samples = []
run_seconds = float(sys.argv[1]) if len(sys.argv) > 1 else 30
start = time.time()

while time.time() - start < run_seconds:
    total_lag = 0
    for s in STREAMS:
        try:
            info = r.xinfo_groups(s)
            for g in info:
                if g.get("name") == GROUP:
                    total_lag += g.get("lag") or 0
        except redis.exceptions.ResponseError:
            pass
    samples.append({"t": round(time.time() - start, 2), "total_lag": total_lag})
    time.sleep(0.5)

with open("lag_samples.json", "w") as f:
    json.dump(samples, f)

print(f"Captured {len(samples)} lag samples over {run_seconds}s")
for s in samples:
    print(f"  t={s['t']:>6}s  lag={s['total_lag']}")
