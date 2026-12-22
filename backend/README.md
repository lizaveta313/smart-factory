# FastAPI Backend

FastAPI обслуживает запросы к PostgreSQL и читает метрики через Flink REST. История и карточки оборудования читаются при HTTP-запросе. Метрики выдаются из памяти процесса. OpenAPI и Swagger UI доступны на `/openapi.json` и `/docs`. [Контракты и примеры](../docs/API.md).

## Запуск

Для новой рабочей копии создайте `.env` на основе `.env.example`. В существующий `.env` добавьте `POSTGRES_READER_USER` и `POSTGRES_READER_PASSWORD`, сохранив параметры действующего стенда. Используйте отдельный пароль reader. Значения из примера предназначены для локальной разработки.

```bash
docker compose up -d --wait postgres
docker compose --profile persistence run --build --rm database-init
docker compose --profile apps up -d --build --wait backend
curl -fsS http://127.0.0.1:8000/health/live
curl -fsS http://127.0.0.1:8000/health/ready
```

Для работающего потока запустите Kafka и Flink, подайте job штатным `bash scripts/submit_flink.sh` и запустите симулятор согласно README. Backend может стартовать до схемы или при временном отказе любой зависимости. Пустая пара переменных reader отключает PostgreSQL, единственная заданная переменная вызывает ошибку конфигурации при старте. После изменения настроек окружения пересоздайте контейнер. При возврате доступности настроенной БД или Flink пул и сборщик восстанавливаются в том же процессе. [Порядок запуска процессора](../docs/OPERATIONS.md#запуск).

## Конфигурация

| Параметр | Значение по умолчанию и назначение |
| --- | --- |
| `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB` | `postgres`, `5432`, `smart_factory`. Внутренний адрес Compose. |
| `POSTGRES_READER_USER`, `POSTGRES_READER_PASSWORD` | Пара переменных для отдельного логина. |
| `POSTGRES_POOL_MIN_SIZE`, `POSTGRES_POOL_MAX_SIZE` | `1`, `8`. Не более 32 соединений на worker. Очередь ожидания ограничена восьмикратным максимумом пула. |
| `POSTGRES_CONNECT_TIMEOUT_SECONDS`, `POSTGRES_POOL_TIMEOUT_SECONDS`, `POSTGRES_STATEMENT_TIMEOUT_MS` | `3 с`, `2 с`, `2500 мс`. Ограничения подключения, ожидания соединения и выполнения SQL. Внешний дедлайн чтения равен сумме ожидания и statement timeout плюс 1 с. |
| `FLINK_REST_URL`, `FLINK_REST_TIMEOUT_SECONDS` | `http://jobmanager:8081`, `2 с`. Один общий дедлайн на REST-цикл и таймаут HTTPX. |
| `BACKEND_METRICS_POLL_SECONDS`, `BACKEND_METRICS_STALE_SECONDS`, `BACKEND_METRICS_MAX_AGE_SECONDS` | `5`, `15`, `60` секунд. Период, граница свежести и максимальный возраст снимка. |
| `BACKEND_EQUIPMENT_ACTIVITY_SECONDS`, `BACKEND_LATENCY_WINDOW_SECONDS` | `30`, `60` секунд. Порог статуса и окно latency. |
| `BACKEND_LOG_LEVEL` | `INFO`. Настраивает JSON-логи backend. |

## Reader и схема

`database-init` применяет штатные миграции, заполняет каталог и идемпотентно настраивает reader в транзакции. Reader получает `CONNECT`, `USAGE` на `public` и `SELECT` на `equipment`, `equipment_latest`, `window_aggregates`, `anomalies` и `factory_schema_migrations`. Provisioning проверяет отдельный логин, отсутствие членства в других ролях, административных атрибутов, прав записи в прикладные таблицы, `CREATE` в `public` и `EXECUTE` на `persist_final_window`. Пароль передаётся через окружение. В команде настройки роли используется SCRAM-верификатор. Повторный запуск применяет текущий пароль из окружения.

У роли и соединений пула задан `default_transaction_read_only=on`. Постоянные объекты и прикладные таблицы защищены ACL, даже если пользователь явно перейдёт в транзакцию `READ WRITE`. Права `PUBLIC` существующих баз сохраняются, включая стандартный PostgreSQL `TEMPORARY` для сессий с `READ WRITE`. [Права PostgreSQL 16](https://www.postgresql.org/docs/16/ddl-priv.html).

Readiness сверяет версии, имена и SHA-256 миграций по компактному журналу. Проверяются effective privileges reader и read-only режим сессии. При недоступной БД возвращается `database: unavailable`, при несовместимой схеме или правах — `database: schema_not_ready`. Liveness проверяет только HTTP-процесс.

## Код и выполнение

| Файл | Ответственность |
| --- | --- |
| `main.py` | Фабрика FastAPI, lifespan, пул, один HTTPX client, JSON-ошибки и request ID. |
| `config.py`, `models.py` | Настройки окружения и типизированные REST-модели. |
| `api.py`, `pagination.py` | Маршруты, формирование ответа, диапазоны и проверка keyset-курсоров. |
| `repository.py` | Асинхронный параметризованный SQL, readiness и live latency. |
| `flink.py`, `collector.py` | Чтение REST, проверка попыток, дельта счётчиков и кэш источников. |
| `diagnostics.py` | Структурированные события и ошибки API. |

В lifespan пул открывается без ожидания заполнения. Запросы используют короткие autocommit-сессии с `TimeZone=UTC`. SQL выполняет фильтрацию, сортировку и `LIMIT limit+1`. Overview использует один снимок statement. При SIGTERM Uvicorn ждёт запросы до 8 с, lifespan отменяет и дожидается обоих циклов, затем закрывает HTTPX и пул. Compose даёт контейнеру 15 с до принудительной остановки. Один worker использует один пул и по одному циклу на источник. При нескольких workers число подключений и REST-запросов растёт, а кэши независимы.

## Наблюдаемость

Сборщик опрашивает два источника независимо. `ok` означает последний успешный снимок моложе порога свежести. `stale` возникает сразу после неуспешной попытки или достижения порога свежести. На максимальном возрасте поля очищаются до `null`, статус становится `unavailable`, а timestamp последнего успеха сохраняется. Самые ранние ответы до первого успеха имеют `observed_at: null`. Overview использует статус pipeline только из `ok`. Метрики кластера могут быть доступны при отсутствии job или при нескольких активных job с именем `smart-factory-streaming`.

Flink client обращается к `/overview`, `/jobs/overview`, `/jobs/{jobid}`, `/jobs/{jobid}/checkpoints`, деталям вершин и `/subtasks/{index}/metrics?get=...` для `validate-records` и `process-telemetry`. На REST-цикл действует общий дедлайн, одновременно идут до 8 запросов, до 128 subtasks на наблюдаемый оператор. Идентификаторы `validate-records.received_total`, `validate-records.invalid_total`, `process-telemetry.accepted_total`, `process-telemetry.duplicate_total` и `process-telemetry.too_late_total` агрегируются, только если доступны на всех subtasks оператора. Карта попыток сверяется до и после чтения счётчиков. Flink REST держит промежуточный кэш метрик, а съём между операторами неатомарен. Для Kafka Table source сборщик обнаруживает `pendingRecords` после регистрации gauge и суммирует значения по ожидаемым subtasks одного source vertex. При отсутствии или неоднозначности gauge значение `null`. [REST Flink 1.20](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/rest_api/), [Kafka source metrics](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/#monitoring).

Событие `http_request` содержит ID, метод, шаблон маршрута, HTTP-код и длительность. ID возвращается как `X-Request-ID`. Стандартный access log Uvicorn отключён в Compose. Переходы источников, таймауты запросов к БД, сброс счётчика и clock skew регистрируются отдельными JSON-событиями. Сообщения внутренних исключений и query strings исключены из журналов и HTTP-ошибок.
