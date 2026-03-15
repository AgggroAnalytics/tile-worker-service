import math
import os
import signal
import sys
from typing import Any, Protocol

from messaging import MessageContext, RabbitConsumer
from storage import OutboxStore


class StoreFactory(Protocol):
    def __call__(self):
        """Return (inbox_store, outbox_store) with process-local DB connections."""
        ...


from pyproj import Transformer
from shapely.geometry import box, mapping, shape
from shapely.ops import transform

from tiles.helpers import extract_polygonal, get_utm_crs, normalize_polygonal

MAIN_EXCHANGE = "field.tiles.exchange"
DLX_EXCHANGE = "field.tiles.dlx"

MAIN_QUEUE = "field.tiles.main"
RETRY_QUEUE = "field.tiles.retry"
DEAD_QUEUE = "field.tiles.dlq"

RABBIT_URL = os.getenv("RABBIT_URL", "amqp://guest:guest@localhost:5672/")


class TilesWorker:
    """Consumes tile-cut tasks from RabbitMQ, writes results to outbox (no direct publish)."""

    def __init__(self, store_factory: "StoreFactory"):
        """
        store_factory: callable() -> (InboxStore, OutboxStore). Called in worker process
        to get per-process DB connections.
        """
        self.store_factory = store_factory

    def worker_main(self) -> None:
        inbox_store, outbox_store = self.store_factory()
        consumer = RabbitConsumer(
            main_exchange=MAIN_EXCHANGE,
            main_queue=MAIN_QUEUE,
            dead_exchange=DLX_EXCHANGE,
            retry_queue=RETRY_QUEUE,
            dead_queue=DEAD_QUEUE,
            process_message=self.process,
            inbox_store=inbox_store,
            on_success=lambda res, ctx, *, commit=True: self._on_success(
                res, ctx, outbox_store, commit=commit
            ),
        )
        consumer.connect(RABBIT_URL)
        consumer.declare()
        consumer.start()

        def shutdown(*_):
            consumer.shutdown()
            sys.exit(0)

        signal.signal(signal.SIGINT, shutdown)
        signal.signal(signal.SIGTERM, shutdown)

    def _on_success(
        self,
        result: dict[str, Any],
        ctx: MessageContext,
        outbox_store: OutboxStore,
        *,
        commit: bool = True,
    ) -> None:
        """Write result to outbox (same transaction as mark_processed when commit=False)."""
        if not ctx.reply_to:
            return
        outbox_store.insert(
            message_key=ctx.message_id,
            correlation_id=ctx.correlation_id,
            reply_to=ctx.reply_to,
            payload=result,
            commit=commit,
        )

    def process(self, payload: dict[str, Any]) -> dict[str, Any]:
        """
        payload format:
        {
          "field_id": int,
          "field_geom": <GeoJSON Polygon|MultiPolygon> | <GeoJSON Feature> | <GeoJSON FeatureCollection>,
          "tile_size_m": 50,           # optional
          "min_coverage_ratio": 0.0,   # optional
          "include_tile_geom": False   # optional
        }

        returns:
          {"field_id": int, "tiles": [... tile data]}
        """
        field_id = int(payload["field_id"])
        tile_size_m = float(payload.get("tile_size_m", 50))
        min_coverage_ratio = float(payload.get("min_coverage_ratio", 0.0))
        include_tile_geom = bool(payload.get("include_tile_geom", False))

        geometry_input = payload["field_geom"]

        # support raw geometry, Feature, or FeatureCollection(1..n merged logically by shape)
        if geometry_input.get("type") == "Feature":
            geom_wgs84 = shape(geometry_input["geometry"])
        elif geometry_input.get("type") == "FeatureCollection":
            features = geometry_input.get("features", [])
            if not features:
                return {"field_id": field_id, "tiles": []}
            geoms = [shape(f["geometry"]) for f in features]
            merged = geoms[0]
            for g in geoms[1:]:
                merged = merged.union(g)
            geom_wgs84 = merged
        else:
            geom_wgs84 = shape(geometry_input)

        if geom_wgs84.is_empty:
            return {"field_id": field_id, "tiles": []}

        geom_wgs84 = normalize_polygonal(extract_polygonal(geom_wgs84))
        centroid = geom_wgs84.centroid

        utm_crs = get_utm_crs(centroid.x, centroid.y)
        to_utm = Transformer.from_crs("EPSG:4326", utm_crs, always_xy=True).transform
        to_wgs84 = Transformer.from_crs(utm_crs, "EPSG:4326", always_xy=True).transform

        geom_utm = transform(to_utm, geom_wgs84)

        minx, miny, maxx, maxy = geom_utm.bounds

        start_x = math.floor(minx / tile_size_m) * tile_size_m
        start_y = math.floor(miny / tile_size_m) * tile_size_m
        end_x = math.ceil(maxx / tile_size_m) * tile_size_m
        end_y = math.ceil(maxy / tile_size_m) * tile_size_m

        tiles: list[dict[str, Any]] = []

        grid_y = 0
        y = start_y
        while y < end_y:
            grid_x = 0
            x = start_x
            while x < end_x:
                tile_geom_utm = box(x, y, x + tile_size_m, y + tile_size_m)

                if not tile_geom_utm.intersects(geom_utm):
                    x += tile_size_m
                    grid_x += 1
                    continue

                analysis_geom_utm = tile_geom_utm.intersection(geom_utm)
                analysis_geom_utm = extract_polygonal(analysis_geom_utm)

                if analysis_geom_utm is None or analysis_geom_utm.is_empty:
                    x += tile_size_m
                    grid_x += 1
                    continue

                coverage_ratio = float(analysis_geom_utm.area / tile_geom_utm.area)
                if coverage_ratio < min_coverage_ratio:
                    x += tile_size_m
                    grid_x += 1
                    continue

                analysis_geom_wgs84 = transform(to_wgs84, analysis_geom_utm)
                tile_geom_wgs84 = transform(to_wgs84, tile_geom_utm)

                tile_id = f"{grid_x}:{grid_y}"

                tile_data: dict[str, Any] = {
                    "tile_id": tile_id,
                    "grid_x": grid_x,
                    "grid_y": grid_y,
                    "coverage_ratio": coverage_ratio,
                    "is_clipped": coverage_ratio < 0.999999,
                    "tile_size_m": tile_size_m,
                    "geometry": mapping(analysis_geom_wgs84),
                }
                if include_tile_geom:
                    tile_data["tile_geom"] = mapping(tile_geom_wgs84)

                tiles.append(tile_data)

                x += tile_size_m
                grid_x += 1

            y += tile_size_m
            grid_y += 1

        return {"field_id": field_id, "tiles": tiles}
