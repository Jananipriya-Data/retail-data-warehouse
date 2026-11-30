#!/usr/bin/env python3
"""Fetch DummyJSON products (paginated) and write to local data/ or S3 raw."""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import requests

try:
    import boto3
except ImportError:
    boto3 = None

BASE = "https://dummyjson.com/products"


def fetch_all_products(limit: int = 100) -> list[dict]:
    products: list[dict] = []
    skip = 0
    page_size = 30
    while len(products) < limit:
        r = requests.get(f"{BASE}?limit={page_size}&skip={skip}", timeout=30)
        r.raise_for_status()
        batch = r.json().get("products", [])
        if not batch:
            break
        products.extend(batch)
        skip += page_size
        if len(batch) < page_size:
            break
    return products[:limit]


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--bucket")
    p.add_argument("--profile")
    p.add_argument("--local-dir", default="data/raw/api/products")
    args = p.parse_args()

    products = fetch_all_products(100)
    payload = {
        "ingest_ts": datetime.now(timezone.utc).isoformat(),
        "products": products,
    }
    body = json.dumps(payload).encode("utf-8")
    dt = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    key = f"raw/api/products/dt={dt}/products.json"

    if args.bucket:
        if not boto3:
            raise SystemExit("boto3 required for S3 upload")
        session = boto3.Session(profile_name=args.profile) if args.profile else boto3.Session()
        session.client("s3").put_object(Bucket=args.bucket, Key=key, Body=body, ContentType="application/json")
        print(f"s3://{args.bucket}/{key} ({len(products)} products)")
    else:
        dest = Path(args.local_dir) / f"dt={dt}"
        dest.mkdir(parents=True, exist_ok=True)
        (dest / "products.json").write_bytes(body)
        print(f"wrote {dest / 'products.json'} ({len(products)} products)")


if __name__ == "__main__":
    main()