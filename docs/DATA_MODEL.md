# Модель данных и контракты

## Телеметрия

Значение Kafka — JSON UTF-8 по схеме v1. Ключ — UTF-8 `device_id`. Время сериализуется в UTC с точностью до миллисекунд, суффикс `Z` обязателен. `event_time` — время замера, `published_at` — время первого предоставления неизменяемого сообщения producer для отправки. Повторные отправки одного события сохраняют ID и payload. `event_id` — UUIDv5 в пространстве прогона `RUN_ID`, полученный из `device_id` и номера замера устройства. UUID прогона создаётся отдельно для каждого независимого live-запуска. Для воспроизведения теста фиксируются `RUN_ID`, `RANDOM_SEED`, `START_TIME_UTC` и конфигурация.

[JSON Schema v1](../contracts/sensor-event-v1.schema.json) задаёт обязательные поля, допустимые типы оборудования, абсолютные пределы показаний и формат времени. Схема применяется к локальным строкам JSONL и к значениям Kafka без завершающего перевода строки. В локальном режиме `published_at` фиксируется при передаче выходному адаптеру. Для UUIDv5 симулятор использует имя `<device_id>:<номер замера от 1>`.

Диагностика Kafka включает `format`-проверки JSON Schema и сверку Kafka key. Валидатор отклоняет нечисловые и бесконечные значения, повторяющиеся JSON-ключи и показания точнее тысячной. Перед агрегацией каждое число из JSON переводится в целые тысячные единицы на основе его десятичного представления. Внутренний `Row` Flink хранит время события и публикации в Unix epoch ms, показания в `MAP<STRING, LONG>`, а `source` содержит координаты Kafka, `LogAppendTime` и два исходных байтовых поля. `published_at` не может предшествовать `event_time` более чем на 2 с или быть позже Kafka LogAppendTime более чем на 2 с. Ровно 2 с на обеих границах допустимы. Каталог проверяет соответствие типа и точного набора датчиков. Показания вне абсолютных ограничений схемы отклоняются как невалидные. Показания вне рабочего порога в абсолютных пределах проходят валидацию. Flink использует их для обнаружения аномалий.

### Профили v1

Температура — °C, вибрация — среднеквадратичная скорость в мм/с, давление — избыточное в bar, влажность — относительная в %, мощность — мгновенная активная в kW. Все диапазоны включительные и заданы для синтетического оборудования. Они используются как пороги аномалий, а нормальная генерация проходит преимущественно в середине диапазона. Мощность отражает интенсивность энергопотребления. История накопленной энергии в kWh в MVP не рассчитывается.

Рабочие диапазоны, точные наборы датчиков, префиксы ID и порядок типов определяет [машиночитаемый каталог профилей v1](../contracts/equipment-v1.json). Идентификаторы формируются [по порядку каталога](../producer/README.md#компоненты).

Пример значения для Kafka key `motor-001`. В этом событии температура выше порога 80 °C.

```json
{
  "schema_version": 1,
  "event_id": "047fccce-c0c0-5d91-8d58-e1c47acc81ff",
  "device_id": "motor-001",
  "device_type": "electric_motor",
  "event_time": "2026-12-09T09:00:02.000Z",
  "published_at": "2026-12-09T09:00:02.020Z",
  "readings": {"temperature_c": 86.4, "vibration_mm_s": 2.7, "power_kw": 8.3}
}
```

## Отклонённые записи Kafka

В топике `sensor-events-rejected` значение содержит координаты источника и классификацию. Сырые байты сохраняются в виде Base64 максимум для первых 4096 байт. При tombstone `payload_base64=null`, `payload_size_bytes=0`. Для `too_late` идентификаторы события известны. Для прочих причин каждый идентификатор заполняется только после соответствующей проверки. Диагностическое сообщение содержит стабильное описание без секретов и без вставки исходного payload.

[JSON Schema отклонённых записей v1](../contracts/rejected-event-v1.schema.json) задаёт поля и причины отклонения. В штатной конфигурации `topic` равен `sensor-events`. Ключ отклонённых сообщений Kafka равен `null`.

```json
{
  "schema_version": 1,
  "topic": "sensor-events",
  "partition": 2,
  "offset": 43,
  "reason": "invalid_json",
  "detail": "Invalid or unsupported JSON document",
  "event_id": null,
  "device_id": null,
  "payload_base64": "ew==",
  "payload_size_bytes": 1,
  "truncated": false
}
```

## Типизированные результаты Flink

Flink формирует latest-кандидаты, окна `tumbling_10s` и `sliding_60s_10s` и аномалии. Временные поля в `Row` выражены в epoch ms. В диагностических объектах они записываются с UTC-смещением `Z`. Счётчики хранятся в `LONG`. `readings`, значения аномалий и `stats.avg/min/max` передаются числами в физических единицах. Среднее округляется до тысячной по `ROUND_HALF_EVEN`. При полном профиле `stats.<sensor>.count` равен `event_count` окна.

`window_start` включается, `window_end` исключается. Логические ключи окон и аномалий совпадают с ключами таблиц ниже. Latest содержит кандидата для каждого допущенного события. Версию в БД определит сравнение `(event_time, event_id)`. `detected_at` отражает processing time и может измениться при повторном вычислении. PostgreSQL устанавливает поля `first_persisted_at` и `computed_at` при записи соответствующей версии. [Поля потоков и их сериализация](STREAM_PROCESSING.md#контракты-выходов).

## PostgreSQL

Все обязательные поля имеют `NOT NULL`. Столбцы времени используют `timestamptz`, соединения читают и пишут в UTC. `double precision` хранит числовые показания одной аномалии. Показания latest и статистика окна представлены объектами `jsonb` с фиксированными ключами, определёнными контрактом v1.

| Таблица | Поля | Ключи и ограничения |
| --- | --- | --- |
| `equipment` | `device_id text`, `device_type text`, `display_name text`, `profile_version integer`, `created_at timestamptz` | PK `device_id`. CHECK допустимых типов и положительной версии. Повторное наполнение сохраняет тип уже зарегистрированного устройства. |
| `equipment_latest` | `device_id text`, `event_id uuid`, `event_time timestamptz`, `published_at timestamptz`, `first_persisted_at timestamptz`, `readings jsonb`, `has_anomaly boolean` | PK / FK `device_id → equipment`. `first_persisted_at` задаёт PostgreSQL через `clock_timestamp()` при записи новой версии состояния. |
| `window_aggregates` | `device_id text`, `window_kind text`, `window_start timestamptz`, `window_end timestamptz`, `event_count bigint`, `stats jsonb`, `computed_at timestamptz` | PK `(device_id, window_kind, window_start)`, FK `device_id → equipment`. CHECK `event_count > 0`, поддерживаемые виды и длительность 10 или 60 секунд по виду, начало выровнено по 10 секундам Unix epoch. |
| `anomalies` | `device_id text`, `event_id uuid`, `sensor text`, `event_time timestamptz`, `value double precision`, `threshold double precision`, `direction text`, `profile_version integer`, `detected_at timestamptz` | PK `(device_id, event_id, sensor)`, FK `device_id → equipment`. CHECK допустимых датчиков, `direction IN ('below', 'above')` и положительной версии. |

`stats` имеет ключи датчиков устройства. Значение каждого ключа — объект с `count` (целое), `avg`, `min`, `max` (числа в единицах датчика). Каждый принятый замер содержит полный набор датчиков профиля, поэтому `count` каждого датчика равен `event_count`. При выводе `avg` округляется до трёх знаков с округлением ближайшего с выбором чётного на середине. Для объединения интервалов Flink использует исходные суммы.

Для запросов предусмотрены `equipment(device_type, device_id)`, `equipment_latest(event_time)`, `window_aggregates(window_kind, window_end, device_id)`, `window_aggregates(device_id, window_kind, window_end)`, `anomalies(event_time DESC, device_id, event_id, sensor)` и `anomalies(device_id, event_time DESC, event_id, sensor)`. Для очистки окон предусмотрен отдельный `window_aggregates(window_end)`. PK создают собственные уникальные индексы. Эффективность индексов на репрезентативной истории требует дополнительных измерений.

- Latest вставляется через `INSERT ... ON CONFLICT DO UPDATE` с условием `(EXCLUDED.event_time, EXCLUDED.event_id) > (equipment_latest.event_time, equipment_latest.event_id)`. UUID используется как стабильный порядок при совпадении времён. Replay той же версии не меняет `first_persisted_at`.
- Первый сохранённый финальный агрегат канонический. Идентичный повтор сохраняет `computed_at`. При расхождении в `window_end`, `event_count` или `stats` PostgreSQL сохраняет каноническую строку и первый образец конфликта в `window_result_conflicts`.
- При restore сброшенный watermark позволяет старому событию повторно открыть очищенное окно. Если первым сохранён частичный результат, он также становится каноническим. Полный исторический пересчёт выполняется отдельно. [Поведение watermark](FLINK_RECOVERY.md#watermark-ttl-и-доставка), [запись PostgreSQL](POSTGRESQL.md#правила-записи).
- Для аномалий применяется `ON CONFLICT DO NOTHING`. Порог и версия сохраняются с результатом и остаются доступны после изменения профиля.
- Агрегаты хранятся 7 суток по `window_end`, аномалии — 30 суток по `event_time`. Задача обслуживания запускает удаление ограниченными пачками раз в час. Граница удаления строгая. Значение ровно на cutoff сохраняется. Latest и каталог сохраняются. Конфликты удаляются вместе с каноническими окнами. Очистка после аварийного replay может повторно удалить восстановленные строки за пределами retention. Для нагрузки оценивается фактический объём и длительность очистки.

## REST API

Контракт чтения использует JSON и пути версии `/api/v1`. Временные метки ответа имеют формат UTC из схемы телеметрии. Исторические запросы используют `from` включительно и `to` исключительно, по умолчанию последние 60 минут до первого запроса серии. В отсутствие `from` начало вычисляется как `to − 60 минут`. В отсутствие `to` верхней границей служит время первого запроса. Вход принимает ISO 8601 с обязательным `Z` или числовым смещением и точностью до микросекунд. `from < to`, максимальный диапазон — 7 суток для окон и Overview, 30 суток для аномалий. Пустая выборка возвращает `200` с `items: []`. Для списка используется `{ "items": [...], "next_cursor": null }` с непрозрачным курсором, фиксирующим фильтры, границы и последнюю позицию. `limit` по умолчанию 100, допустимо 1–500. Новые строки перед курсором становятся видны при новом запросе с первой страницы.

| GET | Параметры | Ответ и порядок |
| --- | --- | --- |
| `/health/live` | — | `{"status": "ok"}`, процесс принимает запросы. |
| `/health/ready` | — | `{status, database}`. `200` при доступной БД, совместимой схеме и правах reader, иначе `503`. Поле `database` принимает `ok`, `unavailable` или `schema_not_ready`. |
| `/api/v1/overview` | `from`, `to`, `device_id?`, `device_type?` | `{as_of, from, to, known_devices, active_devices, finalized_events, anomaly_count, pipeline_status}`. `finalized_events` суммирует `event_count` только по tumbling с `window_end` в интервале. `anomaly_count` считает строки по `event_time`. Число устройств относится к текущему снимку с тем же фильтром устройств. |
| `/api/v1/equipment` | `device_type?`, `status?`, `limit`, `cursor` | Страница объектов `Equipment` по `device_id ASC`. Для фильтра активности время `as_of` фиксируется в курсоре. |
| `/api/v1/equipment/{device_id}` | — | Объект `Equipment`, включая latest при наличии, либо `404`. |
| `/api/v1/aggregates` | `device_id?`, `device_type?`, `window_kind` (по умолчанию `tumbling_10s`), `sensor?`, `from`, `to`, `limit`, `cursor` | Страница `{device_id, window_kind, window_start, window_end, event_count, stats}` по `window_end ASC, device_id ASC`. Время фильтруется по `window_end`. При `sensor` возвращаются окна с этим ключом, в `stats` оставляется выбранный датчик. |
| `/api/v1/anomalies` | `device_id?`, `device_type?`, `sensor?`, `direction?`, `from`, `to`, `limit`, `cursor` | Страница записей `anomalies` с полем `unit` по `event_time DESC, device_id ASC, event_id ASC, sensor ASC`. Время фильтруется по `event_time`. |
| `/api/v1/streaming/metrics` | — | Снимок `StreamingMetrics`, поля доступны независимо. При сбое источника возвращает `200` с явным состоянием источника. |

`Equipment` содержит `device_id`, `device_type`, `display_name`, `status`, `as_of`, `latest`. `latest` — `null` или объект `{event_id, event_time, published_at, first_persisted_at, readings, has_anomaly}`. При отсутствии latest статус `no_data`, при `as_of - event_time > 30 s` — `inactive`, иначе `warning` при аномалии или `normal`. `active_devices` включает `warning` и `normal`. Порог активности настраивается для профилей с низкой частотой. Статус job для Overview принимает `running`, `recovering`, `stopped` или `unknown`.

`StreamingMetrics` содержит `as_of`, `flink_observed_at`, `database_observed_at`, `flink_status` и `database_status` (каждый `ok`, `stale` или `unavailable`). Числовые поля могут быть `null`, если источник или сравнимый снимок отсутствует.

| Поле | Тип и смысл |
| --- | --- |
| `job_id`, `job_status`, `parallelism`, `task_managers`, `slots_total`, `slots_available` | Строковые идентификатор и статус, целые характеристики выполнения по REST. |
| `received_total`, `accepted_total`, `invalid_total`, `duplicate_total`, `too_late_total` | Целые счётчики наблюдаемой попытки job. Между операторами снимки могут различаться на записи в обработке. |
| `accepted_per_second`, `source_pending_records` | Число принятых событий в секунду по двум снимкам и сумма `pendingRecords` по subtasks Kafka source. При отсутствии полного измерения сумма равна `null`. |
| `last_completed_checkpoint_at`, `failed_checkpoints_total` | UTC и целый счётчик по Flink REST. |
| `latest_write_latency_p50_ms`, `latest_write_latency_p95_ms`, `latest_write_latency_samples`, `latest_write_latency_window_s` | Числа и размер выборки по строкам latest, записанным за последние 60 с. Задержка вычисляется от `published_at`. При пустой выборке перцентили `null`. P95 вычисляется при размере выборки от 20. Время публикации тоже должно попадать в окно. При отрицательном значении для выборки перцентили `null`, в логах фиксируется смещение часов. |

В примере строка `items` содержит исторический агрегат для одного датчика.

```json
{
  "device_id": "motor-001",
  "window_kind": "tumbling_10s",
  "window_start": "2026-12-09T09:00:00.000Z",
  "window_end": "2026-12-09T09:00:10.000Z",
  "event_count": 2,
  "stats": {"temperature_c": {"count": 2, "avg": 72.2, "min": 58.0, "max": 86.4}}
}
```

Для `404`, `422`, `500` и `503` используется `{error: {code, message, details}}`, где `details` — массив объектов `{field, reason}`. `422` означает некорректный параметр, интервал или несовпадающий с фильтрами курсор. `503` для запросов, требующих БД, означает её недоступность. Liveness и readiness используют отдельный компактный формат health-ответа.

API использует диапазон UTC 0001–9999 и возвращает `500 timestamp_out_of_range`, если выбранная строка содержит непредставимую дату. Для полностью более ранних окон остаётся SQL-доступ. Курсор хранит микросекунды, диапазон, фильтры и позицию. Между страницами используется новый снимок PostgreSQL. [Форматы и примеры API](API.md).

Overview учитывает статус pipeline из Flink при `flink_status=ok`. Сбой источника помечает пригодный снимок как `stale`. После максимального возраста поля источника становятся `null`, timestamp последнего успеха сохраняется. Политика first-persisted-wins остаётся в силе. Диагностика конфликтующих окон доступна администратору PostgreSQL. [Сборщик и настройки](../backend/README.md#наблюдаемость).
