# Postgres CDC Pipeline — Logical Replication + Redis Streams

A thin-but-real implementation of Postgres CDC -> stream -> consumer, built
solo over a few sessions to actually measure the patterns rather than just
claim them. This was a self-directed learning project, not a production
system or a team build — every number below came from one actual run.

## Architecture (what's actually running, not what's aspirational)

```mermaid
flowchart TD
    A[Postgres, single instance<br/>customers/orders/payments/shipments] -->|logical replication slot<br/>wal2json plugin| B[cdc_poller.py<br/>single process<br/>polls every 50ms]
    B --> C[Redis Streams, single instance<br/>cdc:customers / orders / payments / shipments]
    C -->|consumer group<br/>warehouse_consumer| D[consumer.py<br/>single process<br/>batched idempotent upserts]
    D --> E[DuckDB mirror tables<br/>warehouse.duckdb]
    F[load_generator.py<br/>single process] -->|24,000 inserts| A
    G[lag_sampler.py] -. "samples every 500ms" .-> C
```

Every box is one OS process on one machine. No cluster, no multi-node
broker, no real Kafka/Debezium — see the substitution table below for
exactly what stands in for what and why.

## Methodology — answering the obvious follow-up questions directly

| Question | Answer |
|---|---|
| **What tool generated the load?** | `load_generator.py` — a plain `psycopg2` script doing sequential `INSERT` statements against Postgres. Not a benchmarking tool; just application-style writes. |
| **Single machine?** | Yes. Postgres, Redis, the poller, and the consumer all ran as processes on one sandboxed Linux container. |
| **Number of workers/processes?** | One poller process, one consumer process (single-threaded `xreadgroup` loop), one Postgres connection, one Redis instance. No concurrency beyond Redis's own internal threading. |
| **Why exactly ~315 events/sec?** | It's `events_processed / wall_clock_time` from **one run**. The range "~310-320" reported reflects that re-runs varied slightly, not that the number was picked for effect — see the raw numbers in the table below. |
| **Why did naive writes cap at ~125/sec?** | Each DuckDB `INSERT` was its own implicit transaction (fsync-equivalent overhead per call). Confirmed by profiling: batching ~200-500 events into one transaction per poll cycle removed that per-statement overhead, which is the entire reason for the 2.5x gain — not a tuning trick, a removed bottleneck. |
| **Is consumer lag real lag or simulated?** | Real — read via Redis's native `XINFO GROUPS` `lag` field (Redis 7+), not computed by hand. |

## Stack and honest substitutions

| Original concept | What's actually running here | Why |
|---|---|---|
| Debezium | Direct Postgres **logical replication** via the `wal2json` output plugin | This is the literal mechanism Debezium uses internally (it also subscribes to a logical replication slot). Implementing it directly, rather than running the Debezium Kafka Connect JAR, was the only path available without a JVM/Kafka Connect download -- and arguably demonstrates a deeper understanding of *how* CDC works. |
| Kafka | **Redis Streams** | Couldn't download/run real Kafka brokers in this sandbox (network-restricted, no Docker registry access). Redis Streams has the same core semantics that matter for this exercise: ordered per-topic log, consumer groups, ack/pending tracking, and a native `lag` metric (Redis 7+) -- which is what let us measure real consumer lag, not Kafka itself. |
| Flink/Spark Streaming | A Python consumer process doing windowed/aggregated processing | No JVM stream-processing runtime available; the consumer still does the same job (stateful processing, idempotent writes, checkpointing via ack-after-commit). |

**If asked in an interview:** be upfront that this used Postgres logical
replication + Redis Streams locally, not production Kafka/Debezium -- and
that the underlying CDC/exactly-once/consumer-lag concepts transfer directly,
since they're protocol-level, not vendor-specific.

## How to reproduce

```bash
# System deps (one-time)
apt-get install -y postgresql redis-server postgresql-16-wal2json
pip install psycopg2-binary redis faker duckdb --break-system-packages

# Start services
service postgresql start
redis-server --daemonize yes --port 6379

# Enable logical replication + create source DB/tables (see setup.sql)
# ... ALTER SYSTEM SET wal_level = logical; restart; create db/user/tables;
# ... CREATE PUBLICATION cdc_publication FOR TABLE customers, orders, payments, shipments;
# ... SELECT pg_create_logical_replication_slot('cdc_slot', 'wal2json');

# Run the pipeline + load test (must be ONE shell session -- background
# processes don't survive across separate sandbox tool calls)
python3 cdc_poller.py &
python3 consumer.py &
python3 lag_sampler.py 60 &
python3 load_generator.py
# ... wait for drain, then kill the background processes

# Standalone correctness tests (no live pipeline needed)
python3 test_idempotency_and_dlq.py
```

## Real numbers captured from this exact run (June 2026)

| Metric | Result |
|---|---|
| Source rows inserted (customers/orders/payments/shipments) | 24,000 rows |
| Source-side insert rate | ~330-440 rows/sec (varied by run) |
| CDC poll interval | 50ms |
| Consumer throughput (after batching writes into one DuckDB transaction per poll cycle) | ~310-320 events/sec sustained |
| **First consumer design (one DuckDB transaction per event)** | **~120-130 events/sec — the bottleneck** |
| **After batching fix** | **~2.5x throughput improvement** |
| End-to-end latency (Postgres commit -> consumer applied), n=24,000 | median 2.23s / p95 2.96s / p99 3.16s |
| Queue-wait component of that latency | median 1.83s (i.e., latency was dominated by queueing, not processing -- consumer was running near its throughput ceiling) |
| Consumer lag during sustained near-saturation load | oscillated ~124-632 events |
| Consumer lag after burst ended | drained to **0** within the post-burst window (confirmed via Redis's native `XINFO GROUPS` lag field) |
| Idempotency test: same event redelivered 3x | exactly 1 row in the mirror table (no duplicates) |
| Dead-letter test: malformed event (missing required columns) | correctly routed to `dlq_log`, mirror table unaffected, consumer did not crash |
| Schema evolution test: `ALTER TABLE customers ADD first_name, last_name` | old-style rows (full_name only) tagged `v1`, true new-style rows (first/last populated) tagged `v2`; both coexist correctly |

## A real bug found and fixed during this build (good interview material)

The first version of the schema-version classifier tagged a row as "v2" if
the `first_name` *column* was present in the captured change -- but after
`ALTER TABLE`, wal2json reports **every** subsequent row's current full
column set, including old-style rows that never populated `first_name`.
That misclassified old-style rows as new-style purely because the column
now existed (with a NULL value). Fixed by checking whether `first_name` was
actually **populated**, not just present. This is a realistic schema-evolution
gotcha: column existence and column adoption are different things, and
naive "does the column exist" checks will misclassify data during a
rolling migration.

## Notes for resume / interview honesty
- Ran on a single local machine against synthetic OLTP traffic, not
  production data. Frame as a self-directed build to learn and benchmark
  the CDC pattern, not a production deployment.
- The consumer throughput ceiling (~310-320 events/sec) reflects DuckDB
  write performance on this machine, not a fundamental limit of the
  architecture -- a real warehouse/sink with proper batched COPY semantics
  would go faster. Worth saying that out loud if asked, rather than
  implying the number is a ceiling on the pattern itself.
