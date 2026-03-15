# tile-worker-service

Сервис нарезки тайлов: получает задания через RabbitMQ (field_id + GeoJSON поля), возвращает {field_id, tiles: [...]}. Реализован паттерн **inbox + outbox**: воркеры только пишут результаты в outbox, отдельный процесс рассылает их в RabbitMQ.

## Структура проекта

```
├── main.py              # Точка входа (tile-воркеры + outbox publisher)
├── storage/             # Inbox/outbox хранилища (Postgres)
│   ├── inbox.py
│   └── outbox.py
├── messaging/           # RabbitMQ consumer (очереди, retry, DLQ)
│   └── consumer.py
├── tiles/               # Логика нарезки тайлов
│   ├── worker.py
│   ├── outbox_publisher.py
│   └── helpers.py
├── db/
│   └── schema.sql
├── k8s/                 # Манифесты для Tilt
├── scripts/             # CLI для проверки (публикация в Rabbit, инспекция)
│   ├── fixtures/        # Примеры GeoJSON
│   └── output/          # Артефакты скриптов (в .gitignore)
```

## Запуск (K8s + Tilt)

Из корня **aggrov4**:

```bash
tilt up
```

Поднимутся: Postgres, RabbitMQ, миграция схемы, tile-worker. Проброс портов: RabbitMQ 5672, 15672 (Management UI: http://localhost:15672).

Скрипты для проверки нарезки и инспекции результата — в [scripts/README.md](scripts/README.md). Кратко:

```bash
# запрос с сохранением результата в файл
uv run python scripts/request_tiles.py --geojson scripts/fixtures/sample_field.geojson -o scripts/output/tiles.geojson

# только отправить в очередь
uv run python scripts/publish_geojson.py scripts/fixtures/sample_field.geojson

# посмотреть outbox в БД (после port-forward на postgres)
uv run python scripts/inspect_outbox.py
```

## Архитектура

```
                    ┌─────────────────┐
  Request (queue)   │  Tile workers    │   write result
  ─────────────────►│  (N процессов)  │──────────────────► outbox_messages (DB)
  reply_to,         │  inbox claim     │
  correlation_id    │  process → outbox│
                    └─────────────────┘
                                         pending
                                              │
                    ┌─────────────────┐      │ poll + claim
                    │ Outbox publisher │◄─────┘
                    │ (M процессов)    │   publish to reply_to queue
                    └────────┬────────┘
                             │
  Response (reply_to queue)   ▼
  ◄──────────────────────── RabbitMQ
```

- **Inbox**: при получении сообщения делается `claim(message_id)` в БД; при успехе обрабатываем, затем `mark_processed` / при ошибке `mark_failed`. Идемпотентность и защита от повторной обработки.
- **Outbox**: результат не публикуется в Rabbit из воркера. Воркер пишет запись в `outbox_messages` (payload, reply_to, correlation_id). **Outbox publisher** в цикле забирает pending-записи (с захватом `publishing` + `claimed_at`), шлёт в очередь `reply_to` и помечает `sent` / `failed`.

Запуск: tile-воркеры + outbox publisher(ы). Конфиг через env: `DATABASE_URL`, `RABBIT_URL`, `NUM_TILE_WORKERS`, `NUM_OUTBOX_PUBLISHERS`.

## Схема БД

```bash
psql -f db/schema.sql ...
```

- `inbox_messages` — ключ сообщения, статус (processing / processed / failed).
- `outbox_messages` — что отправить (reply_to, correlation_id, payload), статус (pending / publishing / sent / failed), при необходимости `claimed_at` для таймаута зависших claim.

## Формат задания

Входное сообщение (JSON):

- `field_id` (int) — идентификатор поля.
- `field_geom` — GeoJSON Polygon, MultiPolygon, Feature или FeatureCollection.
- `tile_size_m` (по умолчанию 50) — размер тайла в метрах (в UTM).
- `min_coverage_ratio` (опционально) — минимальная доля площади тайла, покрытая полем.
- `include_tile_geom` (опционально) — добавлять ли в каждый тайл его геометрию.

Ответ (в reply-очередь): `{field_id: int, tiles: [... tile data]}`. Каждый элемент в `tiles` содержит tile_id, grid_x, grid_y, coverage_ratio, geometry и при необходимости tile_geom. В запросе должны быть заданы `reply_to` и при необходимости `correlation_id`.
