#!/usr/bin/env python3
"""Read PG cdc_outbox and write CDC JSON files to local data/ or S3."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import psycopg

try:
    import boto3
except ImportError:
    boto3 = None

ENTITY_MAP = {
    "customers": "raw/pg/customers",
    "order_lines": "raw/pg/orders",
    "payments": "raw/pg/payments",
}

DSN = "postgresql://retail:retail_dev_only@localhost:5433/retail_oltp"


def export_batch(conn, entity: str, limit: int = 5000) -> list[dict]:
    with conn.transaction():
        result = conn.execute(
            """
            SELECT id, entity, op, pk, before_row, after_row, event_ts
            FROM cdc_outbox
            WHERE entity = %s AND exported = FALSE
            ORDER BY id
            LIMIT %s
            """,
            (entity, limit),
        )
        rows = [dict(r) for r in result.mappings().all()]
        ids = [r["id"] for r in rows]
        if ids:
            conn.execute("UPDATE cdc_outbox SET exported = TRUE WHERE id = ANY(%s)", (ids,))
    events = []
    for r in rows:
        events.append(
            {
                "op": r["op"],
                "pk": r["pk"],
                "before_row": r["before_row"],
                "after_row": r["after_row"],
                "event_ts": r["event_ts"].isoformat(),
                "id": r["id"],
            }
        )
    return events


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--bucket")
    p.add_argument("--profile")
    p.add_argument("--local-only", action="store_true")
    p.add_argument("--dsn", default=DSN)
    args = p.parse_args()

    dt = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    with psycopg.connect(args.dsn) as conn:
        for entity, prefix in ENTITY_MAP.items():
            events = export_batch(conn, entity)
            if not events:
                print(f"no pending CDC for {entity}")
                continue
            body = json.dumps(events).encode("utf-8")
            rel = f"{prefix}/dt={dt}/cdc_{entity}.json"
            if args.bucket and not args.local_only:
                session = boto3.Session(profile_name=args.profile) if args.profile else boto3.Session()
                session.client("s3").put_object(Bucket=args.bucket, Key=rel, Body=body, ContentType="application/json")
                print(f"s3://{args.bucket}/{rel} ({len(events)} events)")
            else:
                dest = Path("data") / rel
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(body)
                print(f"wrote {dest} ({len(events)} events)")


if __name__ == "__main__":
    main()