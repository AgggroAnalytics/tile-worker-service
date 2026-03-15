#!/usr/bin/env python3
"""
Опубликовать GeoJSON поле в RabbitMQ (очередь нарезки тайлов).
Ответ придёт в очередь field.tiles.replies (correlation_id = message_id запроса).
Использование:
  uv run python scripts/publish_geojson.py field.json
  uv run python scripts/publish_geojson.py field1.json field2.json
"""
import json
import os
import sys
import uuid

import pika

EXCHANGE = "field.tiles.exchange"
ROUTING_KEY = "field.tiles.main"
REPLY_QUEUE = "field.tiles.replies"
RABBIT_URL = os.getenv("RABBIT_URL", "amqp://guest:guest@localhost:5672/")


def publish_one(path: str, ch, field_id: int, tile_size_m: float = 50, min_coverage_ratio: float = 0) -> str:
    with open(path) as f:
        data = json.load(f)
    field_geom = data if data.get("type") in ("Feature", "FeatureCollection", "Polygon", "MultiPolygon") else data
    payload = {
        "field_id": field_id,
        "field_geom": field_geom,
        "tile_size_m": tile_size_m,
        "min_coverage_ratio": min_coverage_ratio,
        "include_tile_geom": False,
    }

    message_id = str(uuid.uuid4())
    body = json.dumps(payload).encode("utf-8")
    props = pika.BasicProperties(
        content_type="application/json",
        message_id=message_id,
        correlation_id=message_id,
        reply_to=REPLY_QUEUE,
        delivery_mode=2,
    )
    ch.basic_publish(
        exchange=EXCHANGE,
        routing_key=ROUTING_KEY,
        body=body,
        mandatory=True,
        properties=props,
    )
    return message_id


def main() -> None:
    if len(sys.argv) < 2:
        print("Usage: publish_geojson.py [--field-id ID] <file.json> [file2.json ...]", file=sys.stderr)
        sys.exit(1)

    args = sys.argv[1:]
    field_id = 1
    if args[0] == "--field-id" and len(args) >= 3:
        field_id = int(args[1])
        args = args[2:]
    paths = args

    params = pika.URLParameters(RABBIT_URL)
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    ch.confirm_delivery()
    ch.queue_declare(REPLY_QUEUE, durable=True)
    ch.exchange_declare(EXCHANGE, exchange_type="direct", durable=True)

    for i, path in enumerate(paths):
        if not os.path.isfile(path):
            print(f"Skip (not a file): {path}", file=sys.stderr)
            continue
        fid = field_id + i
        msg_id = publish_one(path, ch, field_id=fid)
        print(f"Published {path} (field_id={fid}) -> message_id={msg_id} (reply will go to {REPLY_QUEUE})")

    conn.close()


if __name__ == "__main__":
    main()
