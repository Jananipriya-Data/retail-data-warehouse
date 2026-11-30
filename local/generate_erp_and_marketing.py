#!/usr/bin/env python3
"""Generate ERP suppliers/inventory and marketing clickstream sample files."""

from __future__ import annotations

import argparse
import csv
import json
import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    import boto3
except ImportError:
    boto3 = None


def gen_suppliers(n: int = 50) -> list[dict]:
    return [
        {
            "supplier_id": f"S{i:04d}",
            "name": f"Supplier {i}",
            "country": random.choice(["AU", "NZ", "SG", "US"]),
            "rating": round(random.uniform(3.0, 5.0), 1),
        }
        for i in range(1, n + 1)
    ]


def gen_inventory(n: int = 300) -> list[dict]:
    rows = []
    for i in range(1, n + 1):
        rows.append(
            {
                "inventory_id": f"INV{i:06d}",
                "supplier_id": f"S{(i % 50) + 1:04d}",
                "product_id": str((i % 100) + 1),
                "as_of_date": (datetime.now(timezone.utc).date() - timedelta(days=i % 14)).isoformat(),
                "on_hand_qty": random.randint(0, 500),
            }
        )
    return rows


def gen_clickstream(n: int = 2500) -> list[dict]:
    types = ["view", "add_to_cart", "purchase", "search"]
    base = datetime.now(timezone.utc) - timedelta(days=3)
    events = []
    for _ in range(n):
        events.append(
            {
                "event_id": str(uuid.uuid4()),
                "customer_id": f"C{(random.randint(1, 300)):06d}",
                "product_id": str(random.randint(1, 100)),
                "event_ts": (base + timedelta(seconds=random.randint(0, 259200))).isoformat(),
                "event_type": random.choice(types),
            }
        )
    return events


def upload_or_local(bucket: str | None, profile: str | None, key: str, data: bytes, content_type: str) -> None:
    if bucket:
        session = boto3.Session(profile_name=profile) if profile else boto3.Session()
        session.client("s3").put_object(Bucket=bucket, Key=key, Body=data, ContentType=content_type)
        print(f"s3://{bucket}/{key}")
    else:
        dest = Path("data") / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)
        print(dest)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--bucket")
    p.add_argument("--profile")
    args = p.parse_args()

    dt = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    suppliers = gen_suppliers(50)
    inv = gen_inventory(300)
    events = gen_clickstream(2500)

    import io

    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=suppliers[0].keys())
    w.writeheader()
    w.writerows(suppliers)
    upload_or_local(args.bucket, args.profile, f"raw/erp/suppliers/dt={dt}/suppliers.csv", buf.getvalue().encode(), "text/csv")

    upload_or_local(
        args.bucket,
        args.profile,
        f"raw/erp/inventory/dt={dt}/inventory.json",
        json.dumps(inv).encode(),
        "application/json",
    )
    upload_or_local(
        args.bucket,
        args.profile,
        f"raw/mkt/events/dt={dt}/events.json",
        json.dumps(events).encode(),
        "application/json",
    )


if __name__ == "__main__":
    main()