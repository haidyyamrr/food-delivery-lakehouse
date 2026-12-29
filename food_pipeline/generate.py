"""Create synthetic food delivery CSV files, with deliberate mistakes to clean later."""

import csv
import os
import random
from datetime import datetime, timedelta

CITIES = ["Cairo", "Giza", "Alexandria"]
CUISINES = ["Egyptian", "Italian", "Burgers", "Sushi", "Desserts"]
STATUSES = ["delivered"] * 17 + ["cancelled"] * 3


def _write(path, header, rows):
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)


def generate_files(folder, n_orders=5000, seed=42):
    """Write customers.csv, restaurants.csv and orders.csv. Same seed, same data."""
    rng = random.Random(seed)
    os.makedirs(folder, exist_ok=True)

    customers = [[f"C{i:04d}", f"Customer {i}", rng.choice(CITIES)] for i in range(1, 501)]
    restaurants = [
        [f"R{i:03d}", f"Restaurant {i}", rng.choice(CUISINES), rng.choice(CITIES)]
        for i in range(1, 41)
    ]

    orders = []
    start = datetime(2026, 1, 1)
    for i in range(1, n_orders + 1):
        ts = start + timedelta(minutes=rng.randint(0, 90 * 24 * 60 - 1))
        orders.append([
            f"O{i:06d}",
            ts.strftime("%Y-%m-%d %H:%M:%S"),
            rng.choice(customers)[0],
            rng.choice(restaurants)[0],
            rng.choice(STATUSES),
            f"{rng.uniform(60, 900):.2f}",
            str(rng.randint(15, 75)),
        ])

    # Deliberate mistakes. Each group of rows gets one kind of problem.
    picks = rng.sample(range(n_orders), 250)
    for i in picks[0:50]:
        orders[i][2] = ""                    # missing customer
    for i in picks[50:100]:
        orders[i][5] = "-" + orders[i][5]    # negative amount
    for i in picks[100:150]:
        orders[i][1] = "not a date"          # unreadable timestamp
    for i in picks[150:200]:
        orders[i][3] = "R999"                # restaurant that does not exist
    for i in picks[200:250]:
        orders[i][4] = f" {orders[i][4].upper()} "  # messy text, fixable
    orders += [list(orders[i]) for i in rng.sample(range(n_orders), 100)]  # duplicates
    rng.shuffle(orders)

    _write(f"{folder}/customers.csv", ["customer_id", "customer_name", "city"], customers)
    _write(f"{folder}/restaurants.csv",
           ["restaurant_id", "restaurant_name", "cuisine", "city"], restaurants)
    _write(f"{folder}/orders.csv",
           ["order_id", "order_ts", "customer_id", "restaurant_id", "status",
            "amount_egp", "delivery_minutes"], orders)
