"""
Generates a burst of writes into Postgres (the CDC source) to drive
real throughput/latency measurements through the poller -> Redis -> consumer
pipeline. Uses execute_values for fast bulk inserts on the source side
(this is the OLTP source system, not the analytics path).
"""
import psycopg2
import random
import time
import sys
from faker import Faker

fake = Faker()
random.seed(7)

PG_DSN = "host=localhost dbname=cdc_source user=cdc_user password=cdc_pass"

N_CUSTOMERS = 2000
N_ORDERS = 8000
N_PAYMENTS = 8000
N_SHIPMENTS = 6000


def main():
    conn = psycopg2.connect(PG_DSN)
    conn.autocommit = True
    cur = conn.cursor()

    t0 = time.time()
    print(f"Inserting {N_CUSTOMERS} customers...")
    for i in range(N_CUSTOMERS):
        cur.execute(
            "INSERT INTO customers (full_name, email) VALUES (%s, %s)",
            (fake.name(), fake.email())
        )

    cur.execute("SELECT customer_id FROM customers ORDER BY customer_id DESC LIMIT %s", (N_CUSTOMERS,))
    customer_ids = [r[0] for r in cur.fetchall()]

    print(f"Inserting {N_ORDERS} orders...")
    order_ids = []
    for i in range(N_ORDERS):
        cust_id = random.choice(customer_ids)
        total = round(random.uniform(10, 500), 2)
        status = random.choice(["pending", "completed", "completed", "cancelled"])
        cur.execute(
            "INSERT INTO orders (customer_id, order_total, status) VALUES (%s, %s, %s) RETURNING order_id",
            (cust_id, total, status)
        )
        order_ids.append(cur.fetchone()[0])

    print(f"Inserting {N_PAYMENTS} payments...")
    for i in range(N_PAYMENTS):
        oid = random.choice(order_ids)
        amount = round(random.uniform(10, 500), 2)
        method = random.choice(["credit_card", "debit_card", "paypal"])
        cur.execute(
            "INSERT INTO payments (order_id, amount, payment_method) VALUES (%s, %s, %s)",
            (oid, amount, method)
        )

    print(f"Inserting {N_SHIPMENTS} shipments...")
    for i in range(N_SHIPMENTS):
        oid = random.choice(order_ids)
        carrier = random.choice(["UPS", "FedEx", "USPS", "DHL"])
        cur.execute(
            "INSERT INTO shipments (order_id, carrier, status) VALUES (%s, %s, %s)",
            (oid, carrier, "in_transit")
        )

    elapsed = time.time() - t0
    total_rows = N_CUSTOMERS + N_ORDERS + N_PAYMENTS + N_SHIPMENTS
    print(f"\nInserted {total_rows} rows into Postgres in {elapsed:.2f}s ({total_rows/elapsed:.0f} rows/sec source-side)")

    cur.close()
    conn.close()


if __name__ == "__main__":
    main()
