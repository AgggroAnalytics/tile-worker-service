#!/usr/bin/env python3
"""
Отправить GeoJSON поле в очередь нарезки тайлов, дождаться ответа и сохранить результат.
Использование:
  uv run python scripts/request_tiles.py --geojson field.json --output tiles.geojson
  uv run python scripts/request_tiles.py --geojson field.json   # вывод в stdout
"""
import argparse
import json
import os
import sys
import uuid

import pika

EXCHANGE = "field.tiles.exchange"
ROUTING_KEY = "field.tiles.main"
REPLY_QUEUE = "field.tiles.replies"
RABBIT_URL = os.getenv("RABBIT_URL", "amqp://guest:guest@localhost:5672/")
TIMEOUT_S = 60


def main() -> None:
    parser = argparse.ArgumentParser(description="Request tile cut and save result GeoJSON")
    parser.add_argument("--geojson", required=True, help="Path to input GeoJSON file (Polygon/Feature/FeatureCollection)")
    parser.add_argument("--field-id", type=int, required=True, help="Field ID (integer)")
    parser.add_argument("--output", "-o", help="Path to write result JSON (default: stdout)")
    parser.add_argument("--tile-size", type=float, default=50, help="tile_size_m (default 50)")
    parser.add_argument("--min-coverage", type=float, default=0, help="min_coverage_ratio (default 0)")
    parser.add_argument("--include-tile-geom", action="store_true", help="Include tile geometry in properties")
    parser.add_argument("--timeout", type=int, default=TIMEOUT_S, help="Wait timeout seconds (default 60)")
    args = parser.parse_args()

    with open(args.geojson) as f:
        data = json.load(f)

    # Payload: field_id + field_geom + optional params
    field_geom = data
    payload = {
        "field_id": args.field_id,
        "field_geom": field_geom,
        "tile_size_m": args.tile_size,
        "min_coverage_ratio": args.min_coverage,
        "include_tile_geom": args.include_tile_geom,
    }

    message_id = str(uuid.uuid4())
    correlation_id = str(uuid.uuid4())

    params = pika.URLParameters(RABBIT_URL)
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    ch.confirm_delivery()

    # Reply queue must exist so outbox publisher can route the result
    ch.queue_declare(REPLY_QUEUE, durable=True)
    ch.exchange_declare(EXCHANGE, exchange_type="direct", durable=True)

    # Publish request
    body = json.dumps(payload).encode("utf-8")
    props = pika.BasicProperties(
        content_type="application/json",
        message_id=message_id,
        correlation_id=correlation_id,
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

    # Wait for one reply with matching correlation_id (poll with timeout)
    result_body = None
    waited = 0
    while waited < args.timeout:
        method, props, body = ch.basic_get(queue=REPLY_QUEUE, auto_ack=False)
        if method is None:
            conn.process_data_events(time_limit=1)
            waited += 1
            continue
        if props and getattr(props, "correlation_id", None) == correlation_id:
            ch.basic_ack(method.delivery_tag)
            result_body = body
            break
        # Not our reply: nack and requeue so another consumer can take it
        ch.basic_nack(method.delivery_tag, requeue=True)
        waited += 1
    conn.close()

    if result_body is None:
        print("Timeout: no reply received. Check worker logs and RabbitMQ queues.", file=sys.stderr)
        sys.exit(1)

    result = json.loads(result_body.decode("utf-8"))
    out = json.dumps(result, ensure_ascii=False, indent=2)
    if args.output:
        with open(args.output, "w") as f:
            f.write(out)
        print(f"Wrote {len(result.get('tiles', []))} tiles to {args.output}", file=sys.stderr)
    else:
        print(out)


if __name__ == "__main__":
    main()
