"""
Tile worker service: consumes tile-cut tasks from RabbitMQ, writes results to outbox.
Outbox publisher worker sends outbox messages to RabbitMQ (reply queues).
"""
import os
import multiprocessing

import psycopg

from storage import PgInboxStore, PgOutboxStore
from tiles.outbox_publisher import OutboxPublisher
from tiles.worker import TilesWorker

NUM_TILE_WORKERS = int(os.getenv("NUM_TILE_WORKERS", "4"))
NUM_OUTBOX_PUBLISHERS = int(os.getenv("NUM_OUTBOX_PUBLISHERS", "1"))

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:secret@localhost:5432/mydb",
)


def _make_conn():
    return psycopg.connect(DATABASE_URL)


def _tile_store_factory():
    """Called in each tile worker process. Returns (inbox_store, outbox_store)."""
    conn = _make_conn()
    return PgInboxStore(conn), PgOutboxStore(conn)


def _outbox_store_factory():
    """Called in outbox publisher process."""
    return PgOutboxStore(_make_conn())


def main() -> None:
    workers: list[multiprocessing.Process] = []

    tile_worker = TilesWorker(store_factory=_tile_store_factory)
    for _ in range(NUM_TILE_WORKERS):
        p = multiprocessing.Process(target=tile_worker.worker_main)
        p.start()
        workers.append(p)

    outbox_publisher = OutboxPublisher(outbox_store_factory=_outbox_store_factory)
    for _ in range(NUM_OUTBOX_PUBLISHERS):
        p = multiprocessing.Process(target=outbox_publisher.run)
        p.start()
        workers.append(p)

    try:
        for p in workers:
            p.join()
    except KeyboardInterrupt:
        for p in workers:
            p.terminate()
        for p in workers:
            p.join()


if __name__ == "__main__":
    main()
