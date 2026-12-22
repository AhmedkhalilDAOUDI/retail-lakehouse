"""Generate synthetic point-of-sale CSV exports for a fictional retailer."""
import argparse
import csv
import io
import random
from datetime import date
from pathlib import Path

STORES = {"CAS01": "Casablanca", "RAB01": "Rabat", "TNG01": "Tangier", "MRK01": "Marrakech"}
PRODUCTS = {"P001": ("Milk", 8), "P002": ("Bread", 4), "P003": ("Olive oil", 70),
            "P004": ("Rice", 18), "P005": ("Tea", 25)}
FIELDS = ("transaction_id", "sale_date", "store_id", "city", "product_id",
          "product_name", "quantity", "unit_price_mad")


def parse_day(value):
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError("Use YYYY-MM-DD")
    return value


def generate(root, day, rows_per_store=100):
    day = parse_day(day)
    if rows_per_store < 3:
        raise ValueError("At least three rows per store are required.")
    batch = Path(root) / f"date={day}"
    batch.mkdir(parents=True, exist_ok=True)
    count = 0
    for store, city in STORES.items():
        rng = random.Random(f"{day}:{store}")
        rows = []
        for i in range(rows_per_store):
            product = rng.choice(list(PRODUCTS))
            name, price = PRODUCTS[product]
            rows.append([f"{day}-{store}-{i:06}", day, store, city, product,
                         name, rng.randint(1, 5), price])
        # Deliberately imperfect raw data for the next (Silver) milestone.
        rows[1][-1] = ""
        rows[2][-2] = -1
        rows.append(rows[0].copy())
        buffer = io.StringIO(newline="")
        writer = csv.writer(buffer, lineterminator="\n")
        writer.writerow(FIELDS)
        writer.writerows(rows)
        payload = buffer.getvalue().encode("utf-8")
        path = batch / f"store-{store}.csv"
        if path.exists():
            if path.read_bytes() != payload:
                raise FileExistsError(f"Will not overwrite different source export: {path}")
        else:
            with path.open("xb") as f:
                f.write(payload)
        count += len(rows)
    return count


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source", type=Path, default=Path("data/source"))
    p.add_argument("--date", required=True)
    p.add_argument("--rows-per-store", type=int, default=100)
    args = p.parse_args()
    count = generate(args.source, args.date, args.rows_per_store)
    print(f"Generated {count} raw sales rows in {len(STORES)} source files.")
    print("Includes intentional duplicates, missing prices and negative quantities.")


if __name__ == "__main__":
    main()
