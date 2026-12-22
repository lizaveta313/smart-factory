# REST API Smart Factory v1

Swagger UI доступен по `http://127.0.0.1:8000/docs`, машинный контракт по `http://127.0.0.1:8000/openapi.json`. Все восемь маршрутов используют `GET` и отвечают JSON. API открыт на IPv4 loopback в Compose. [Запуск и настройки](../backend/README.md).

## Маршруты и параметры

| Маршрут | Параметры | Схема ответа HTTP 200 |
| --- | --- | --- |
| `/health/live` | — | `status: "ok"`. |
| `/health/ready` | — | `status: "ok"`, `database: "ok"`. При HTTP 503 `status: "unavailable"`, `database: "unavailable"` или `"schema_not_ready"`. |
| `/api/v1/overview` | `from`, `to`, `device_id`, `device_type` | `as_of`, `from`, `to` в UTC, целочисленные `known_devices`, `active_devices`, `finalized_events`, `anomaly_count` и строковый `pipeline_status`. |
| `/api/v1/equipment` | `device_type`, `status`, `limit`, `cursor` | Страница `Equipment` по `device_id ASC`. |
| `/api/v1/equipment/{device_id}` | `device_id` в пути | Один `Equipment`. Неизвестный корректный ID возвращает 404. |
| `/api/v1/aggregates` | `device_id`, `device_type`, `window_kind`, `sensor`, `from`, `to`, `limit`, `cursor` | Страница `{device_id, window_kind, window_start, window_end, event_count, stats}` по `window_end ASC, device_id ASC`. |
| `/api/v1/anomalies` | `device_id`, `device_type`, `sensor`, `direction`, `from`, `to`, `limit`, `cursor` | Страница `{device_id, event_id, sensor, event_time, value, threshold, direction, profile_version, detected_at, unit}` по `event_time DESC, device_id ASC, event_id ASC, sensor ASC`. |
| `/api/v1/streaming/metrics` | — | `StreamingMetrics`. При отказе одного или обоих источников сохраняется HTTP 200. |

`device_id` соответствует `^[a-z][a-z0-9-]{0,62}$`. `device_type` принимает `electric_motor`, `hydraulic_pump`, `compressor`, `conveyor`, `industrial_cooling_system`. Сенсоры и единицы совпадают с общим контрактом.

| `sensor` | `unit` |
| --- | --- |
| `temperature_c` | °C |
| `vibration_mm_s` | мм/с |
| `pressure_bar` | bar |
| `humidity_pct` | % |
| `power_kw` | kW |

`Equipment` содержит `device_id`, `device_type`, `display_name`, `as_of`, `status` и `latest`. `latest` равен `null` до первого события. При наличии он содержит `event_id`, `event_time`, `published_at`, `first_persisted_at`, числовые `readings` по датчикам и boolean `has_anomaly`.

| `status` | Условие |
| --- | --- |
| `no_data` | Устройство в каталоге, `latest` отсутствует. |
| `inactive` | Возраст `latest.event_time` строго больше порога активности, по умолчанию 30 с. |
| `warning` | Событие активно и `has_anomaly=true`. |
| `normal` | Событие активно и `has_anomaly=false`. |

Overview учитывает один фильтр устройств для всех счётчиков. `active_devices` включает `normal` и `warning`. `finalized_events` суммирует `event_count` только для `tumbling_10s`. `anomaly_count` считает строки, включая разные датчики одного события. `pipeline_status` принимает `running`, `recovering`, `stopped`, `unknown`. При недоступном или устаревшем Flink, а также неоднозначном выборе job, приходит `unknown`.

В агрегатах `window_kind` по умолчанию `tumbling_10s`, второй вариант — `sliding_60s_10s`. `stats` содержит объект `{count, avg, min, max}` на датчик. При `sensor` фильтр требует наличия ключа и оставляет только его `stats`. `event_count` сохраняется. Пропущенные окна не дополняются. API читает каноническую первую запись. После restore результат может быть неполным при конфликтующей финализации. Количество конфликтующих ключей доступно оператору через SQL-диагностику с учётом retention. [Правила записи PostgreSQL](POSTGRESQL.md#правила-записи).

Для аномалий `direction` принимает `above` или `below`. `threshold` и `profile_version` относятся к находке на момент обнаружения. Идентификаторы событий передаются строками UUID, показатели передаются числами JSON.

## Время и пагинация

| Вход | Разрешение интервала |
| --- | --- |
| Без `from` и `to` | Последний час до `as_of` первого запроса. |
| Только `from` | От `from` до `as_of` первого запроса. |
| Только `to` | Последний час до `to`. |
| Обе границы | Указанный диапазон. |

Интервал `[from, to)` применяется к `window_end` окон и `event_time` аномалий. Длительность положительна и ограничена 7 сутками для Overview и агрегатов и 30 сутками для аномалий. Вход — календарное `YYYY-MM-DDTHH:MM:SS` с дробью от одной до шести цифр по необходимости и обязательным `Z` или `±HH:MM`. Смещение нормализуется в UTC. Для `curl` используйте `--data-urlencode` для параметров со знаком `+`. Выход использует UTC, три цифры миллисекунд и `Z`. Сортировка и курсор сохраняют микросекунды.

Страница имеет вид `{"items":[…],"next_cursor":null}`. `limit` по умолчанию 100, от 1 до 500. Передайте `next_cursor` и те же фильтры для продолжения. Можно изменить `limit` и опустить границы, уже зафиксированные курсором. Курсор фиксирует исходное время статусов, диапазон и позицию ключа. Он использует версионированный URL-safe Base64 без подписи. Декодированные значения валидируются. Страницы читают PostgreSQL отдельными запросами. Вставки перед курсором становятся видны с первой страницы. Вставки после курсора, изменения latest и retention способны изменить последующие результаты.

Диапазон API охватывает UTC с 0001 по 9999 год. PostgreSQL хранит более ранние и более поздние даты. Целиком более ранние окна доступны через SQL. Для страницы, в которую попало окно с представимым `window_end` и непредставимым `window_start`, API возвращает `500 timestamp_out_of_range`. То же правило действует для непредставимой даты в выбранной строке latest или аномалии. Запись остаётся доступна оператору через SQL. [Календарь PostgreSQL 16](https://www.postgresql.org/docs/16/datatype-datetime.html).

## Метрики и жизненный цикл

| Поля | Тип и семантика |
| --- | --- |
| `as_of`, `flink_observed_at`, `database_observed_at` | UTC. `observed_at` равен `null` до первого успешного измерения и сохраняется при сбое. |
| `flink_status`, `database_status` | `ok`, `stale`, `unavailable`. Числовые показатели и сведения job могут быть `null`. |
| `job_id`, `job_status` | Строковые значения Flink. `null`, если нет единственного активного job. |
| `parallelism`, `task_managers`, `slots_total`, `slots_available` | Целые. `parallelism` — максимум параллелизма вершин выбранного job, остальные из REST кластера. |
| `received_total`, `accepted_total`, `invalid_total`, `duplicate_total`, `too_late_total` | Целые счётчики наблюдаемой попытки. `null`, если метрика отсутствует хотя бы у одного ожидаемого subtask. |
| `accepted_per_second` | Дельта `accepted_total` за монотонный интервал между двумя сравнимыми снимками. Первый снимок, новый job, смена attempt, rescaling, сбой наблюдения и уменьшение счётчика дают `null`. После двух одинаковых измерений возможен `0.0`. |
| `source_pending_records` | Непрочитанные записи Kafka по метрике источника. Сумма по subtasks Kafka source. При отсутствии полного измерения `null`. |
| `last_completed_checkpoint_at`, `failed_checkpoints_total` | UTC последнего ACK завершённого checkpoint и целое число failed по REST. Отсутствие checkpoint даёт `null` для его времени. |
| `latest_write_latency_p50_ms`, `latest_write_latency_p95_ms` | `percentile_cont` от `first_persisted_at - published_at` по текущим latest. Обе исходные метки попадают в live-окно. P95 доступен от 20 строк, P50 от одной. При отрицательной строке оба перцентиля `null`. |
| `latest_write_latency_samples`, `latest_write_latency_window_s` | Размер выборки и длина окна в секундах. Пустая доступная выборка даёт `samples=0`. При истечении снимка значения `null`. |

Lag относится к чтению источника. Checkpoint описывает состояние Flink. Latency описывает запись последнего состояния относительно публикации. Для задержки до видимости по API и гарантий JDBC применяется отдельная методика. [Эксперименты проекта](BENCHMARKS.md), [гарантии записи](POSTGRESQL.md#правила-записи).

## Примеры

```bash
base=http://127.0.0.1:8000
curl -fsS "$base/health/live"
curl -fsS "$base/health/ready"
curl -fsS "$base/api/v1/overview?device_type=electric_motor"
curl -fsS "$base/api/v1/equipment?device_type=electric_motor&limit=2"
curl -fsS "$base/api/v1/equipment/motor-001"
curl -fsS "$base/api/v1/aggregates?device_id=motor-001&sensor=temperature_c"
curl -fsS "$base/api/v1/anomalies?sensor=temperature_c&direction=above"
curl -fsS "$base/api/v1/streaming/metrics"
```

Пример карточки с отсутствующей телеметрией.

```json
{"device_id":"cooling-001","device_type":"industrial_cooling_system","display_name":"Industrial Cooling System 001","status":"no_data","as_of":"2026-12-11T09:00:00.000Z","latest":null}
```

Завершённая пустая страница возвращает HTTP 200.

```json
{"items":[],"next_cursor":null}
```

Ошибки прикладных API используют `error.code`, `error.message` и `error.details`. `details` содержит `field` и `reason` для ошибок параметров. HTTP 404 соответствует отсутствующему устройству, 422 — параметрам, датам и курсорам, 503 — недоступному PostgreSQL или прикладной схеме, 500 — неожиданной ошибке или дате выбранной записи вне диапазона. Для диагностики запроса доступен заголовок `X-Request-ID`.

```json
{"error":{"code":"validation_error","message":"Некорректные параметры запроса","details":[{"field":"limit","reason":"greater_than_equal"}]}}
```
