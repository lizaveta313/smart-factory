# PostgreSQL

PostgreSQL 16 хранит каталог и результаты PyFlink. Полный исходный журнал остаётся в Kafka на срок её retention. FastAPI читает сохранённые результаты под отдельной ролью PostgreSQL.

## Схема

```mermaid
erDiagram
    equipment ||--o| equipment_latest : device_id
    equipment ||--o{ window_aggregates : device_id
    equipment ||--o{ anomalies : device_id
    window_aggregates ||--o| window_result_conflicts : "device_id + kind + start"
    equipment {
        text device_id PK
        text device_type
        text display_name
        int profile_version
        timestamptz created_at
    }
    equipment_latest {
        text device_id PK, FK
        uuid event_id
        timestamptz event_time
        timestamptz published_at
        timestamptz first_persisted_at
        jsonb readings
        boolean has_anomaly
    }
    window_aggregates {
        text device_id PK, FK
        text window_kind PK
        timestamptz window_start PK
        timestamptz window_end
        bigint event_count
        jsonb stats
        timestamptz computed_at
    }
    anomalies {
        text device_id PK, FK
        uuid event_id PK
        text sensor PK
        timestamptz event_time
        double value
        double threshold
        text direction
        int profile_version
        timestamptz detected_at
    }
    window_result_conflicts {
        text device_id PK, FK
        text window_kind PK, FK
        timestamptz window_start PK, FK
        bigint incoming_event_count
        jsonb incoming_stats
        timestamptz first_detected_at
    }
```

[Модель данных](DATA_MODEL.md#postgresql) описывает поля и ограничения. Все они обязательны. PostgreSQL проверяет внешние ключи, виды устройств и окон, датчики, положительные счётчики и версии профилей, JSONB-объекты, конечные значения аномалий и направление относительно порога. Начало окна выровнено по 10 секундам Unix epoch, окончание отстоит на 10 или 60 секунд по виду окна. Каноническое окно и запись о конфликте связаны составным FK с `ON DELETE CASCADE`.

| Таблица | Индексы помимо PK |
| --- | --- |
| `equipment` | `(device_type, device_id)` |
| `equipment_latest` | `(event_time)` |
| `window_aggregates` | `(window_kind, window_end, device_id)`, `(device_id, window_kind, window_end)`, `(window_end)` |
| `anomalies` | `(event_time DESC, device_id, event_id, sensor)`, `(device_id, event_time DESC, event_id, sensor)` |
| `window_result_conflicts` | Используется составной PK. |

## Инициализация

`database-init` в профиле `persistence` ждёт здоровый PostgreSQL. Runner применяет SQL-файлы по непрерывной нумерации. `factory_schema_migrations` хранит версию, имя файла, SHA-256 исходных байтов и время применения. Транзакционная advisory lock сериализует вызовы. Миграции, запись версий и наполнение каталога происходят в одной транзакции. Несовпадение имени или хеша, неизвестная версия и ошибка SQL приводят к ненулевому выходу и откату транзакции. Новый файл добавляется следующей версией. Применённые файлы сохраняются без изменений.

| Версия | Изменение |
| --- | --- |
| `0001_analytics.sql` | Четыре прикладные таблицы, ограничения, индексы и перевод миллисекунд в UTC. |
| `0002_window_conflicts.sql` | Диагностика конфликтов и процедура `persist_final_window`. |

Каталог строится через `producer.catalog.build_catalog` по [общему контракту](../contracts/equipment-v1.json). При `DEVICE_COUNT=20` получается по четыре устройства каждого из пяти типов. Повторный запуск оставляет метки создания прежними. Увеличение счётчика добавляет устройства. Уменьшение оставляет историю и прежние ID в БД, а симулятор и валидатор текущего job работают с настроенным подмножеством. Изменение имени, типа или версии существующего ID требует отдельной миграции и приводит к ошибке проверки совместимости.

В локальном стенде по умолчанию используется роль `POSTGRES_USER` существующего тома. Для разделения привилегий администратор заранее создаёт отдельную login-роль в PostgreSQL и задаёт `POSTGRES_WRITER_USER` и `POSTGRES_WRITER_PASSWORD` в локальном окружении. Init выдаёт ей чтение журнала миграций и каталога, чтение/вставку/обновление latest, вставку аномалий и выполнение процедуры окон. Роль сохранения окон не требует прямой записи агрегатов. Процедура работает с правами владельца, фиксированным `search_path` и квалифицированными именами. Выдача роли чтения для FastAPI описана в [README базы](../database/README.md).

## JDBC

JobManager проверяет подключение, версии и хеши миграций, каталог `DEVICE_COUNT`, права роли и режим `READ COMMITTED` перед построением работающего графа. Три JDBC ветки записывают latest, объединённый поток tumbling/sliding и anomalies. Техническая ветка `window-metrics` и Kafka sink отклонений сохранены. Диагностические режимы предыдущих этапов запускаются с отдельными группами.

| Настройка | По умолчанию |
| --- | --- |
| Сервер | `POSTGRES_HOST=postgres`, `POSTGRES_PORT=5432`, база и роль из окружения |
| Batch и интервал | `JDBC_BATCH_SIZE=500`, `JDBC_BATCH_INTERVAL_MS=500` |
| JDBC retries | `JDBC_MAX_RETRIES=3` |
| Таймауты | `JDBC_CONNECT_TIMEOUT_SECONDS=3`, `JDBC_SOCKET_TIMEOUT_SECONDS=10` |
| Объединение INSERT в multi-row SQL | `reWriteBatchedInserts=false` |

Batch отправляется по размеру, интервалу или на checkpoint. После исчерпания попыток ошибка доходит до Flink. Верхнего предела всего восстановления из одних таймаутов сокета вывести нельзя. Таймауты относятся к операциям соединения и чтения, а затем действует restart strategy. Пароль передаётся параметром JDBC connection options. В URL остаются адрес, база и настройки драйвера. Обёртка PyFlink 1.20.6 ищет сборщик prepared statements в `JdbcOutputFormat`. Для закреплённого JDBC 3.4.0-1.20 мост вызывает тот же Java `JdbcSink.sink` со сборщиком из `RowJdbcOutputFormat`. [Flink JDBC](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/jdbc/), [свойства pgJDBC](https://jdbc.postgresql.org/documentation/use/).

Python map преобразует типизированные аналитические `Row` в типизированные скаляры JDBC. Prepared statements приводят строки UUID и JSON к `uuid` и `jsonb`. Числа сериализуются числовыми JSON-токенами, сериализация отвергает NaN и Infinity. Flink округляет среднее до тысячных по `ROUND_HALF_EVEN` до сериализации. `LONG` передаётся как `bigint`, значения аномалий как `double precision`, флаг как `boolean`. Функция `factory_timestamp_ms` преобразует целые сутки и остаток миллисекунд по отдельности и возвращает `timestamptz` в UTC. Это сохраняет отрицательную epoch и точность до миллисекунд. Sliding-окна для события начала 1 г. н. э. могут начинаться в 1 г. до н. э. При проверке такой границы используйте `extract(epoch FROM window_start)` или текст SQL. Python `datetime` представляет годы от 1 до 9999 н. э.

## Правила записи

**Latest.** `INSERT … ON CONFLICT DO UPDATE` обновляет строку только при строго большей паре `(event_time, event_id)`. PostgreSQL сравнивает UUID при равном времени. Запись новой версии получает `clock_timestamp()`. При старой или одинаковой версии PostgreSQL сохраняет всю строку, включая `first_persisted_at`. Эта метка отражает время выполнения операции в БД, видимость commit приходит позже.

**Окна.** Первое сохранённое финальное окно становится каноническим. Процедура пытается вставить окно, затем при занятом PK читает и удерживает ключ канонической записи в той же транзакции. Если cleanup успел удалить окно, INSERT повторяется. При совпадении конца, числа событий и JSONB метаданные сохраняются. При расхождении процедура сохраняет один первый образец на логический ключ с временем обнаружения, поэтому повторы и последующие варианты одного окна занимают одну диагностическую строку. Счётчик конфликтов представляет число затронутых сохранённых окон. SQL-запрос диагностики сопоставляет сохранённый результат и первый образец. [PostgreSQL INSERT](https://www.postgresql.org/docs/16/sql-insert.html), [изоляция транзакций](https://www.postgresql.org/docs/16/transaction-iso.html).

Защита действует с первого сохранения. Если после сбоя первыми пришли частичные данные, они могут стать каноническими даже при последующей доставке полного результата. Сброшенный watermark продолжает влиять на бизнес-классификацию. Корректирующие обновления окон отсутствуют. Полный пересчёт выполняется отдельно, в отдельные целевые таблицы с доступным исходным журналом и контролируемым переключением.

**Аномалии.** `ON CONFLICT DO NOTHING` сохраняет первый результат для `(device_id, event_id, sensor)`, включая `detected_at` как processing time из Flink. Одно событие может создать аномалии нескольких датчиков. При изменении классификации из-за TTL или watermark в БД может появиться новый логический ключ.

## Retention и сбои

| Таблица | Граница удаления |
| --- | --- |
| `window_aggregates` | `window_end < as_of - 7 суток`. Конфликт удаляется вместе с канонической строкой. |
| `anomalies` | `event_time < as_of - 30 суток` |
| Каталог и latest | Хранятся без срока удаления. |

`database-retention` выполняет первый цикл при запуске, затем раз в час. По умолчанию за транзакцию удаляется до 1000 строк, за цикл выполняется до 50 пачек на таблицу. Cleanup фиксирует один UTC cutoff для каждого вида данных, берёт session advisory lock и пропускает строки, занятые другими транзакциями. Метки на границе сохраняются. Логи содержат cutoff, суммарное время цикла, удалённые строки или ошибку. Replay может заново вставить просроченную историю, и следующий цикл удалит её. [Настройки контейнеров](OPERATIONS.md).

Checkpointing `EXACTLY_ONCE` согласует внутреннее состояние Flink и позиции Kafka. JDBC работает в режиме at-least-once, включая повтор пакета, когда фиксация отдельных записей уже произошла. Три JDBC ветки и Kafka sink сохраняют результаты независимо. Уникальные ключи и правила записи ограничивают повторы на уровне строк. Единого commit между Kafka, checkpoints и PostgreSQL нет. При отказе TaskManager или PostgreSQL Flink повторяет обработку от доступного checkpoint согласно бюджету рестартов. Исчерпание бюджета требует рабочего PostgreSQL и явного restore из сохранённого снимка. [Порядок восстановления](FLINK_RECOVERY.md).

## Запуск и диагностика

```bash
docker compose up -d --build --wait --wait-timeout 180 kafka postgres jobmanager taskmanager
bash scripts/submit_flink.sh
docker compose --profile persistence up -d --build database-retention
docker compose --profile persistence run --rm -T database-init cleanup
```

Для первичного наполнения пустой базы `fresh` читает earliest доступные offsets Kafka. Снимок Flink несёт позиции и состояние вычисления. История уже завершённых окон, latest и аномалий из технических sinks автоматически не переносится. См. [порядок запуска и восстановления](FLINK_RECOVERY.md).

SQL из корня проекта можно подать через `psql` внутри контейнера. Используйте роль и базу заданного Compose-проекта.

```bash
docker compose exec -T postgres sh -c 'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < database/queries/diagnostics.sql
```

[Диагностические запросы](../database/queries/diagnostics.sql) показывают количество строк, байты таблиц и индексов, возраст записей и конфликтующие окна. [Примеры SQL-запросов](../database/queries/api_preview.sql) использованы при реализации параметризованного SQL backend. Метрики `numRecordsIn` на стороне Flink отражают обработанные входы операторов. Фиксацию SQL проверяет отдельный запрос к БД.

## Роль чтения API

Задайте `POSTGRES_READER_USER` и `POSTGRES_READER_PASSWORD` отдельно от writer и владельца базы. Повторный `database-init` настраивает логин и проверяет эффективные права в прикладной схеме. Backend использует отдельный readiness и `default_transaction_read_only=on`. Для диагностики конфликтующих окон используется административный запрос `database/queries/diagnostics.sql`. [Настройка доступа](../backend/README.md#reader-и-схема).
