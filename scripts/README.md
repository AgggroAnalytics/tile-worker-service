# Скрипты для проверки нарезки тайлов

После `tilt up` в aggrov4 и поднятия стека (postgres, rabbitmq, tile-worker):

## 1. Запрос с ожиданием ответа (результат в файл / stdout)

```bash
# из корня tile-worker-service
uv run python scripts/request_tiles.py --geojson scripts/fixtures/sample_field.geojson --field-id 1 -o scripts/output/tiles.json
```

Результат — JSON `{field_id, tiles: [...]}`. В каждом тайле: tile_id, grid_x, grid_y, coverage_ratio, geometry и т.д.

Опции:
- `--field-id` — обязательный идентификатор поля (int)
- `--tile-size 50` — размер тайла в метрах (по умолчанию 50)
- `--min-coverage 0.1` — отбрасывать тайлы с покрытием < 10%
- `--include-tile-geom` — добавить геометрию тайла в каждый тайл
- `-o` / `--output` — путь к файлу; без него вывод в stdout

## 2. Только отправить в очередь (без ожидания)

```bash
uv run python scripts/publish_geojson.py field1.geojson field2.geojson
# field_id по умолчанию 1, 2, … для каждого файла; явно: --field-id 10 field1.geojson
uv run python scripts/publish_geojson.py --field-id 10 field1.geojson
```

Ответы придут в очередь `field.tiles.replies`. Чтобы их посмотреть — используйте request_tiles (он создаёт тот же reply_to) или инспектор ниже.

## 3. Инспекция результата

- **RabbitMQ Management** — после `tilt up` порты 5672 и 15672 проброшены. Открой http://localhost:15672 (guest/guest), очереди → `field.tiles.replies` → Get messages.
- **PostgreSQL** — таблица `outbox_messages`: там payload (JSONB) готовых ответов и статус (pending/sent/failed). Подключение к postgres из кластера или порт-форвард: `kubectl port-forward svc/postgres 5432:5432`, затем `psql -h localhost -U postgres -d mydb -c "SELECT id, message_key, status, payload::text FROM outbox_messages ORDER BY id DESC LIMIT 5;"`.
- **Файл** — `request_tiles.py --field-id 1 -o scripts/output/tiles.json`. Каталог `scripts/output/` в .gitignore.
