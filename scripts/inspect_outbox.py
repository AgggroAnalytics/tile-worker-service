#!/usr/bin/env python3
"""
Показать последние записи из outbox_messages (результаты нарезки).
Удобно, если ответы ушли в reply queue и вы хотите посмотреть payload из БД.
  uv run python scripts/inspect_outbox.py
  uv run python scripts/inspect_outbox.py --limit 1 --json   # один последний как JSON
"""
import argparse
import json
import os
import sys

import psycopg

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:secret@localhost:5432/mydb",
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspect outbox_messages table")
    parser.add_argument("--limit", type=int, default=5, help="Max rows (default 5)")
    parser.add_argument("--json", action="store_true", help="Print only payload(s) as JSON")
    parser.add_argument("--status", choices=["pending", "sent", "failed", "publishing"], help="Filter by status")
    args = parser.parse_args()

    conn = psycopg.connect(DATABASE_URL)
    query = """
        SELECT id, message_key, correlation_id, reply_to, status, created_at, sent_at, payload
        FROM outbox_messages
        WHERE (%s::text IS NULL OR status = %s)
        ORDER BY id DESC
        LIMIT %s
    """
    with conn.cursor() as cur:
        cur.execute(query, (args.status, args.status, args.limit))
        rows = cur.fetchall()
    conn.close()

    if not rows:
        print("No rows.", file=sys.stderr)
        return

    if args.json:
        if args.limit == 1 and rows:
            print(json.dumps(rows[0][7], ensure_ascii=False, indent=2))
        else:
            out = [r[7] for r in rows]
            print(json.dumps(out, ensure_ascii=False, indent=2))
        return

    for r in rows:
        id_, key, corr, reply_to, status, created, sent, payload = r
        nfeat = len(payload.get("features", [])) if isinstance(payload, dict) else 0
        print(f"id={id_} message_key={key} status={status} reply_to={reply_to} features={nfeat} created={created}")
    print(f"\nTotal: {len(rows)} row(s)", file=sys.stderr)


if __name__ == "__main__":
    main()
