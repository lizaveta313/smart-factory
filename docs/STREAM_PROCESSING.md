# Потоковая обработка

`smart-factory-streaming` читает Kafka, валидирует записи, назначает event time, дедуплицирует события и вычисляет агрегаты и аномалии в keyed state. Рабочие выходы записываются через JDBC, отклонения — в Kafka. [Архитектура](ARCHITECTURE.md) · [Модель данных](DATA_MODEL.md).

## Kafka

### Топики и порядок

| Параметр | `sensor-events` | `sensor-events-rejected` |
| --- | --- | --- |
| Partitions | 6 | 3 |
| Replication factor | 1 | 1 |
| `min.insync.replicas` | `1` | `1` |
| `cleanup.policy` | `delete` | `delete` |
| `retention.ms` | `86400000` | `259200000` |
| `retention.bytes` на партицию | `268435456` | `67108864` |
| `message.timestamp.type` | `LogAppendTime` | Наследуется от брокера |

`kafka-init` ждёт здорового брокера через Compose и вызывает Kafka Admin API. Он создаёт отсутствующие топики, затем сравнивает число партиций, число реплик каждой партиции и значения параметров. Вызовы Admin API используют общий бюджет 40 с после старта процесса. Несовместимость даёт ненулевой код и перечень расхождений. Существующие топики и их параметры сохраняются. Автоматическое создание топиков выключено на брокере и у producer. Журнал удаляет завершённые сегменты по времени и объёму, поэтому лимит объёма считается на партицию и применяется с гранулярностью сегмента. Топик отклонений подготовлен для будущего Flink job. [Параметры топиков Apache Kafka 3.9](https://kafka.apache.org/39/generated/topic_config.html)

`murmur2_random` хэширует непустой key алгоритмом Murmur2, совместимым с Java producer. При неизменных числе партиций и ключе все записи устройства направляются в одну партицию. Offsets задают порядок записи внутри партиции, общего порядка между партициями нет. Искусственное запаздывание приводит к тому, что меньший `event_time` может иметь больший offset. Изменение числа партиций может переместить часть ключей, уже записанные события останутся в прежних партициях. Коллизии хэша и горячие устройства дают перекос. Добавление читающих экземпляров само по себе не распределяет горячий ключ. [Конфигурация librdkafka 2.13.2](https://github.com/confluentinc/librdkafka/blob/v2.13.2/CONFIGURATION.md)

### Настройки producer

| Переменная | Значение по умолчанию | Допустимые значения |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Один или несколько адресов `host:port` через запятую |
| `KAFKA_TOPIC` | `sensor-events` | Входной топик `sensor-events` |
| `KAFKA_CLIENT_ID` | `smart-factory-simulator` | 1–128 букв ASCII, цифр, точек, дефисов или подчёркиваний |
| `KAFKA_LINGER_MS` | `10` | 0–1000 мс |
| `KAFKA_MESSAGE_TIMEOUT_MS` | `5000` | 1000–30000 мс, строго больше `linger.ms` |
| `KAFKA_QUEUE_MAX_MESSAGES` | `4096` | 1–100000 записей |
| `KAFKA_QUEUE_MAX_KBYTES` | `4096` | 1–65536 КиБ суммарного размера сообщений |
| `KAFKA_FLUSH_TIMEOUT_SECONDS` | `6` | 1–30 с |

Гарантии задаёт код адаптера. `enable.idempotence=true`, `acks=all`, `max.in.flight.requests.per.connection=5`, `partitioner=murmur2_random`. Повторы оставлены librdkafka с настройками, согласованными с идемпотентностью. `linger.ms=10` ограничивает ожидание пополнения батча, `batch.num.messages=1000` и `batch.size=131072` ограничивают сборку батча в каждой партиции. LZ4 использует повторяющуюся структуру JSON при небольших затратах CPU. При 100 событиях/с записи распределяются по партициям и часто образуют небольшие батчи. Настройки подтверждения сохраняются при любой интенсивности. Лимит очереди по объёму действует вместе с лимитом числа записей. Сумма размеров сообщений учитывается отдельно от накладных расходов процесса и библиотеки. [Конфигурация librdkafka 2.13.2](https://github.com/confluentinc/librdkafka/blob/v2.13.2/CONFIGURATION.md)

### Подтверждения и исходы

Успех `produce()` означает, что сообщение принято локальной очередью. Успешный delivery callback означает подтверждение брокера при `acks=all`. Между ними `poll(0)` обслуживает callbacks в цикле планировщика, в том числе при ожидании следующего события и во время дренирования очереди задержек. Во время ожидания live-планировщик просыпается не реже раза в 100 мс. `flush` также вызывает callbacks. [Python Producer API](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#producer)

| Счётчик | Семантика |
| --- | --- |
| `generated_total` | Созданные замеры, включая запланированные к задержке. |
| `offered_total` | События, переданные адаптеру. Повтор после `BufferError` не увеличивает счётчик. |
| `enqueued_total` | Успешные постановки в локальную очередь. |
| `acknowledged_total` | Успешные delivery callbacks. |
| `failed_total` | Явные отказы брокера по размеру записи или батча, `acks` либо формату. |
| `unknown_total` | Исходы, для которых запись нельзя подтвердить или исключить, включая `_MSG_TIMED_OUT` и остаток после ограниченного `flush`. |
| `unsent_total` | Финальный остаток созданных событий, которые не попали в очередь producer. |
| `awaiting_enqueue_total` | Замеры, ещё ожидающие постановки в очередь во время прогона. |
| `pending_total` | Принятые локально сообщения без конечного исхода. |
| `anomalies_total`, `delayed_total` | Свойства сгенерированных измерений, могут пересекаться. |

Во время прогона `enqueued_total = acknowledged_total + failed_total + unknown_total + pending_total`. После завершения `pending_total = 0` и `generated_total = acknowledged_total + failed_total + unknown_total + unsent_total`. Политика по умолчанию прекращает генерацию после первого терминального delivery error или fatal client error. Временные client errors допускают продолжение до исчерпания бюджета очереди или таймаута сообщения. При таймауте брокер мог записать событие до потери ответа. Адаптер сохраняет такой исход как `unknown` и не переотправляет его. [Доставка, таймауты и повторы librdkafka 2.13.2](https://github.com/confluentinc/librdkafka/blob/v2.13.2/INTRODUCTION.md#message-reliability)

Идемпотентность защищает партицию от повторной записи и перестановки сообщений из-за внутренних повторов producer в рамках его сессии. Независимые запуски получают новые сессии, а Kafka не дедуплицирует значения по `event_id`. Порядок задаётся очередностью записей в партиции. `acks=all` требует подтверждения от ISR. При RF=1 и min ISR=1 его даёт один брокер. Отказ узла останавливает запись, потеря единственной копии журнала может привести к потере уже подтверждённых данных. Гарантия доставки ограничена сессией producer и сохранностью брокера. Локальная очередь живёт в памяти процесса, при SIGKILL, аварии и потере питания её состояние может быть утрачено. [Идемпотентный producer librdkafka 2.13.2](https://github.com/confluentinc/librdkafka/blob/v2.13.2/INTRODUCTION.md#idempotent-producer)

### Backpressure, завершение и диагностика

После `BufferError` адаптер останавливает генерацию на текущем сообщении. Он вызывает `poll` отрезками до 100 мс и повторяет постановку того же объекта с теми же байтами и полями. Бюджет одной постановки составляет 1 с, при дренировании он ограничивается оставшимся временем. При исчерпании бюджета текущий замер и остаток очереди задержек попадают в `unsent_total`, producer завершает обработку принятых сообщений. Планировщик пропускает пропущенные интервалы по монотонным часам и не создаёт накопившийся поток залпом.

При `SIGINT`, `SIGTERM` и достижении `--count` генерация останавливается. Планировщик ждёт записи из очереди искусственных задержек до 12 с, пока адаптер принимает сообщения. Затем выполняется один ограниченный `flush`. Остаток классифицируется как `unknown`. Максимум на выход из текущей постановки, дренирование и Kafka flush составляет 43 с при разрешённых настройках. В Compose предусмотрено 50 с. Конечный прогон возвращает 0, если сгенерирована заданная серия и все замеры подтверждены. Ошибка доставки, пробел в серии, истечение срока постановки или ошибка контрольного аудита приводят к ненулевому коду.

`stderr` содержит структурированные `started`, `progress`, `draining`, `finished` и события первой ошибки, первого backpressure и фатальной ошибки клиента. Период прогресса составляет 5 с. В лог входят скорости за интервал, число ошибок, outstanding callbacks, пики и текущий объём payload в очереди Kafka и длина очереди задержек. `generation_per_second` и `generation_acknowledged_per_second` в финальной сводке используют время активной генерации. `generated_per_second_full_run` и `acknowledged_per_second` включают дренирование и flush. `callback_latency_mean_ms` берётся из `Message.latency()` для успешных callbacks и характеризует время Kafka producer до подтверждения. `callback_latency_samples` показывает размер выборки. Наблюдение обрывается на границе producer и брокера. [Python Message API](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#message)


## Компоненты

| Файл | Назначение |
| --- | --- |
| `processor/config.py` | Настройки job и границы bounded чтения. |
| `processor/kafka_io.py` | Raw Kafka Table source и `KafkaSink` отклонений. |
| `processor/models.py` | `RawKafkaRecord`, `ValidatedEvent`, причины и сериализация отклонений. |
| `processor/validation.py` | Валидатор чистого Python и проверка каталога. |
| `processor/operators.py` | `ProcessFunction`, счётчики, side output, типы `Row` и event-time strategy. |
| `processor/analytics.py` | Чистые функции классификации, агрегации и порогов. |
| `processor/keyed_processing.py` | `KeyedProcessFunction`, состояние, таймеры, типы выходов и счётчики окон. |
| `processor/diagnostics.py` | Технические sinks и включаемые JSON-трассы. |
| `processor/streaming_job.py` | Точка входа и построение графа. |
| `processor/submit.py`, `scripts/submit_flink.sh` | Проверка Kafka и Flink, защита от повторной подачи и CLI. |
| `producer/catalog.py` | Общий загрузчик профилей и правил ID. Он входит в оба образа. |

## Kafka source и внутренние записи

Table source использует `raw` для ключа и значения `BYTES`. `topic`, `partition`, `offset` и `timestamp` берутся из Kafka metadata. В `UTC` столбец `TIMESTAMP_LTZ(3)` переводится в строку перед `to_data_stream`. Это обходит передачу JVM `Instant` через Python bridge, сохраняя миллисекунды. Python переводит строку в Unix epoch ms через целочисленное деление `timedelta`. У `sensor-events` включён `LogAppendTime`. Bounded тест сравнивает значения Flink с метаданными независимого Kafka consumer и проверяет `timestamp_type=2`.

В штатном запуске source остаётся unbounded и читает с `earliest-offset` при запуске с нуля. Группа `smart-factory-streaming-v1` стабильна между подачами. Kafka auto-commit выключен. Для bounded проверки задаются полные начальные и исключающие конечные offsets всех партиций. Интеграции создают отдельный Compose-проект, его топики и уникальную consumer group.

Внутри Python raw запись содержит координаты, время добавления и оба набора исходных байтов. В валидной ветке типизированный `Row` содержит `schema_version`, `event_id`, `device_id`, `device_type`, `event_time_ms`, `published_at_ms`, `readings_milli` как `MAP<STRING, LONG>` и вложенный `source` с raw metadata и байтами. Для входа используются типы Table bridge, для выхода — `Types.ROW_NAMED`. Python dataclass живёт внутри валидатора. Эти поля поступают в keyed-обработку через `with_event_time`.

## Валидация и отклонения

В порядке приоритета валидатор проверяет следующие условия. Проверки подбирают одну причину на запись за попытку. `event_id` попадает в отклонение после проверки UUIDv5, `device_id` после проверки синтаксиса идентификатора. Для отклонений, где JSON разобрать нельзя, оба поля равны `null`.

| Порядок | Причина | Условие |
| --- | --- | --- |
| 1 | `invalid_schema` | Kafka value равен `null` (tombstone). |
| 2 | `invalid_encoding` | Значение не декодируется как UTF-8. |
| 3 | `invalid_json` | Синтаксис JSON, повтор ключа на любом уровне, NaN, Infinity или числовое представление вне возможностей парсера. |
| 4 | `invalid_schema` | Верхний уровень должен быть объектом, `schema_version` — целым JSON-числом. |
| 5 | `unsupported_schema_version` | Целочисленная версия отличается от 1. |
| 6 | `invalid_schema` | Нарушение JSON Schema вне двух полей времени, UUIDv5 или формата ID, либо точность показаний больше трёх десятичных знаков. Отсутствие обязательного поля относится к этой проверке. |
| 7 | `invalid_timestamp` | Время не соответствует календарю или точному UTC-формату `YYYY-MM-DDTHH:MM:SS.mmmZ`. |
| 8 | `key_mismatch` | Байты ключа отличаются от UTF-8 `device_id`, включая `null` и пустой ключ. |
| 9 | `unknown_device` | Устройство отсутствует в каталоге `DEVICE_COUNT`. |
| 10 | `invalid_profile` | Тип не совпадает с каталогом или набор известных схеме датчиков отличается от профиля. |
| 11 | `invalid_timestamp` | `published_at` более чем на 2000 мс раньше `event_time` либо более чем на 2000 мс позже Kafka `LogAppendTime`. Ровно 2000 мс допустимы. |
| После дедупликации | `too_late` | `event_time_ms <= current_watermark` keyed-оператора. |

Проверка `jsonschema==4.26.0` запускается с `FormatChecker`, календарной проверкой и строгим шаблоном из [Sensor Event v1](../contracts/sensor-event-v1.schema.json). JSON-числа разбираются без двоичной арифметики и переводятся в целые тысячные. JSON Schema ограничивает абсолютные значения, а профиль задаёт рабочие пороги. Показания за рабочим порогом в абсолютных пределах проходят валидацию. UTC-проверка использует стабильное Kafka-время, поэтому replay сохраняет классификацию.

Отклонения идут через `OutputTag("rejected-events", Types.STRING())` и `SimpleStringSchema`. Kafka key равен `null`. Значение следует [Rejected Sensor Record v1](../contracts/rejected-event-v1.schema.json). До 4096 исходных байт кодируются в Base64, `payload_size_bytes` содержит полную длину, `truncated` указывает наличие остатка. У tombstone `payload_base64=null`, размер 0 и `truncated=false`. Стабильное `detail` ограничено 256 символами.

`KafkaSink` использует `AT_LEAST_ONCE`, `acks=all` и checkpointing Flink. При checkpoint writer ожидает подтверждения записей, которые он буферизовал. Повторная обработка может записать отклонение повторно с теми же исходными координатами. Интеграционные тесты проверяют фактическую запись Kafka, checkpoint и replay. JDBC на TaskManager подключён к выходам latest, обоих видов окон и аномалий. Технические sinks используются для диагностических режимов и служебной ветки `window-metrics`. [Типы, пакетная запись и preflight](POSTGRESQL.md#jdbc). [Документация Kafka DataStream connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/#fault-tolerance).

## Event Time, watermarks и UID

`EventTimeAssigner` получает `event_time_ms` из валидированной записи. Watermark на одном экземпляре равен `max_seen_valid_event_time_ms − 5000 − 1`. Один экземпляр может обслуживать несколько партиций. Период эмиссии составляет 200 мс, `with_idleness` помечает вход простаивающим через 15 с с учётом периодического опроса. После перераспределения downstream использует минимум активных входов, исключая простаивающие. Возобновление входа сохраняет монотонность. При остановке всего потока watermark остаётся на последнем значении. Завершение bounded source может поднять watermark до `Long.MAX_VALUE`, поэтому продвижение проверяется на unbounded источнике. [Реализация Flink 1.20.6](https://github.com/apache/flink/blob/release-1.20.6/flink-core/src/main/java/org/apache/flink/api/common/eventtime/BoundedOutOfOrdernessWatermarks.java), [документация watermarks](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/event-time/generating_watermarks/).

У валидатора, возвращаемой из `assign_timestamps_and_watermarks` трансформации, основного Kafka sink и технических sinks есть явные UID `stage5a-…-v1`. Узлы `Source → Calc → TableToDataStream` создаёт planner без публичного API bridge для задания отдельных UID. PyFlink также самостоятельно создаёт `Extract-Timestamp` и `Timestamps/Watermarks`. Имя и UID `event-time` принадлежат возвращаемой обёртке map после них. Преобразования JDBC и sinks получили собственные UID, а UID stateful-оператора и дескрипторы сохранились. [Реализация назначения timestamps в PyFlink 1.20](https://nightlies.apache.org/flink/flink-docs-release-1.20/api/python/_modules/pyflink/datastream/data_stream.html#DataStream.assign_timestamps_and_watermarks).

## Конфигурация

| Переменная | Значение по умолчанию |
| --- | --- |
| `FLINK_PARALLELISM` / `FLINK_MAX_PARALLELISM` | `2` / `128` |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` |
| `KAFKA_TOPIC` / `KAFKA_REJECTED_TOPIC` | `sensor-events` / `sensor-events-rejected` |
| `FLINK_KAFKA_GROUP_ID` | `smart-factory-streaming-v1` |
| `DEVICE_COUNT` | `20`, одинаково для processor и producer |
| `FLINK_OUT_OF_ORDER_MS` | `5000` |
| `FLINK_WATERMARK_INTERVAL_MS` | `200` |
| `FLINK_IDLE_TIMEOUT_MS` | `15000` |
| `FLINK_CHECKPOINT_INTERVAL_MS` | `5000` для согласованного снимка job |
| `FLINK_DEDUP_TTL_MS` | `120000` |
| Tumbling / Sliding / шаг | `10000` / `60000` / `10000` мс, фиксированы контрактом |

Стандартный Compose launcher проверяет оба топика через `kafka-init`, затем готовность JobManager и TaskManager, активные job с тем же именем и свободные slots. Блокировка внутри JobManager сериализует вызовы launcher. CLI job позволяет задать другие имена топиков, если их заранее подготовили с совместимыми настройками, включая `LogAppendTime` для входа.

```bash
docker compose up -d --build --wait --wait-timeout 180 kafka jobmanager taskmanager
bash scripts/submit_flink.sh
curl --max-time 5 http://127.0.0.1:8081/jobs/overview
```

Начальный и конечный offsets каждой партиции топика отклонений доступны в Kafka-диагностике.

```bash
docker compose run --rm --no-deps -T --entrypoint python3 producer \
  -m producer.kafka_read --topic sensor-events-rejected offsets
```

Обычная подача читает с начала доступного журнала. Для плановой остановки используйте `flinkctl.sh stop <job-id>`, затем подайте граф из возвращённого savepoint. Совместимость snapshot проверяется для одного и того же графа. [Checkpointing, команды управления и диагностика](FLINK_RECOVERY.md).

`--offset-range START END` включает bounded source. Формат обоих аргументов — `partition:0,offset:12;partition:1,offset:34;…`. `--validation-only` выбирает граф валидации. `--trace-valid` выбирает тот же граф с `REBALANCE → valid-probe → valid-trace-sink`. `--trace-results` включает JSON-пробы результатов, исходов и таймеров. Диагностические флаги требуют изолированной тестовой группы. Тесты читают stdout TaskManager и `currentInputWatermark` обеих subtasks.

```bash
RUN_FLINK_DOCKER_TESTS=1 python -m pytest -q -s tests/integration/test_flink.py
RUN_STREAM_PROCESSING_DOCKER_TESTS=1 python -m pytest -q -s tests/integration/test_stream_processing.py
```


Флаг `--trace-results` включает диагностические JSON-трассы исходов. `--technical-sinks` предназначен для тестов без JDBC. Штатный граф пишет результаты в PostgreSQL.

## Исходы и состояние

1. `validate-records` отклоняет невалидную запись либо передаёт типизированное событие в `with_event_time`.
2. Оператор `process-telemetry` с UID `stage5b-process-telemetry-v1` получает поток после `key_by(device_id)` со строковым ключом. Значение `maxParallelism` рабочего стенда — 128.
3. `MapState.get(event_id)` определяет `duplicate`. При первом валидном появлении ID записывается сразу, в том числе для будущего исхода `too_late`. Повтор в рамках одного устройства и TTL остаётся дублем при изменении payload. Producer должен сохранять payload при повторной доставке.
4. Для нового ID `event_time_ms <= timer_service.current_watermark()` даёт `too_late`. Отклонение сохраняет исходные координаты, Base64 с пределом 4096 байт и оба проверенных ID. При `event_time_ms > watermark` порядок времени относительно предыдущих записей допустим, исход — `accepted`.
5. Только `accepted` обновляет аккумулятор, создаёт latest-кандидат и по одной аномалии на датчик вне рабочего диапазона. Сравнение строгое и выполняется в целых тысячных. Значение ровно на пороге проходит без аномалии. Все принятые значения участвуют в агрегатах.

В завершённой контрольной серии без сбоя выполняются `received = invalid + duplicate + too_late + accepted` и `valid = duplicate + too_late + accepted`. В активном потоке снимки разных операторов расходятся на данные в обработке и на период сбора метрик.

| Managed state | Ключ и сериализованное значение | Жизненный цикл |
| --- | --- | --- |
| `seen-event-ids-v1` | `MapState<STRING, BOOLEAN>`. ID и признак первой валидной записи. | Processing-time TTL `120000` мс, `OnCreateAndWrite`, `NeverReturnExpired`. При дубле выполняется только чтение. В heap backend включена инкрементальная очистка по 5 ключей. Физическая очистка зависит от активности state. |
| `base-10s-accumulators-v1` | `MapState<LONG, ROW(event_count LONG, sensors MAP<STRING, ROW(count LONG, sum_milli LONG, min_milli LONG, max_milli LONG)>)>`. Ключ MapState — начало базового интервала в epoch ms. | Финальная очистка из callback event-time таймера. Состояние ограничивается продвижением watermark. |

Оба состояния живут внутри ключа `device_id`. TTL ограничивает срок обнаружения дубля. После истечения тот же ID может снова пройти как `accepted` или дать `too_late` по текущему watermark. Job задаёт `python.state.cache-size=0`: это обходит известную проблему чтения просроченного PyFlink state из кэша Beam и увеличивает число обращений к backend. [FLINK-34625](https://issues.apache.org/jira/browse/FLINK-34625), [конфигурация Python worker во Flink 1.20](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/python/python_config/), [Flink State TTL](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/state/#state-time-to-live-ttl).

## Окна и таймеры

При размере базового интервала `B = 10000` мс его начало `S = floor(event_time_ms / B) × B`. Событие входит в `[S, S+B)` и обновляет один аккумулятор. При создании аккумулятора регистрируются таймеры `S + kB − 1` для `k = 1…6`. Flink объединяет регистрации с одинаковым timestamp внутри ключа. [Правила Flink TimerService](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/process_function/#timers).

При вызове на `E − 1` оператор читает по ключам шесть базовых интервалов `[E−60000, E)`. Для `tumbling_10s` берётся последний аккумулятор `[E−10000, E)`, для `sliding_60s_10s` — объединение шести. Пустое окно пропускается. После эмиссии удаляется аккумулятор `E−60000`. Аккумулятор `S` живёт до `S+60000−1`, поскольку более поздние sliding-окна начинаются после `S`. Скачок watermark запускает готовые таймеры по их границам, каждая пара «устройство и timestamp» обрабатывается один раз за попытку.

По каждому датчику `Count = Σ countᵢ`, `Sum = Σ sum_milliᵢ`, `Min = min(min_milliᵢ)`, `Max = max(max_milliᵢ)` по непустым интервалам. `Avg` — точное отношение `Sum / Count`, округлённое до целой тысячной по `ROUND_HALF_EVEN`, затем переведённое в физические единицы. Суммы хранятся и объединяются целыми числами. При записи базы проверяется диапазон signed LONG. Сложение шести сумм использует целые Python произвольной длины. Выходные counts проверяются на signed LONG, превышение диапазона даёт явную ошибку.

Например, для температуры шесть интервалов имеют counts `[1, 2, 0, 3, 1, 1]` и суммы в тысячных `[12000, 30000, 0, 66000, 10000, 18000]`. Counts дают 8, суммы — 136 000, среднее — **17,000 °C**. Равный вес пяти непустых средних дал бы 15,400 °C. Min и max берутся из экстремумов исходных показаний каждого непустого интервала.

Один `KeyedProcessFunction` задаёт единый cutoff для обеих схем окон и разделяет аккумуляторы между ними. На событие приходится одно обновление базы, на таймер — до шести чтений. При прямой передаче в несколько sliding-окон та же запись может дать до шести обновлений состояния. Реализация берёт на себя управление таймерами, удаление и типизацию вместо встроенных оконных assigners и triggers. Аккумуляторы и таймеры могут накапливаться, если один активный вход удерживает watermark на месте. При полном простое окно ждёт следующего продвижения event time. Bounded source завершает оставшиеся окна конечным watermark.

## Контракты выходов

Именованные Flink `Row` используют `LONG` для epoch ms и counts, `DOUBLE` для чисел в физических единицах, вложенные типизированные `MAP` и `ROW` для показаний и статистик. Диагностическая сериализация переводит epoch ms в UTC с точностью до миллисекунды. Границы интервала остаются целыми epoch ms вплоть до внешней сериализации.

| Поток | Поля и ключ |
| --- | --- |
| Latest-кандидаты, основной output | `device_id, event_id, event_time, published_at, readings, has_anomaly`. Кандидат на ключ `device_id`, порядок версии `(event_time, event_id)`. PostgreSQL защищает сохранённый latest от отката и ставит `first_persisted_at` новой версии. |
| Side outputs `tumbling-10s`, `sliding-60s-10s` | `device_id, window_kind, window_start, window_end, event_count, stats`. Stats содержит `count, avg, min, max` на датчик. Ключ `(device_id, window_kind, window_start)`. Границы отражают event time, `computed_at` устанавливается в БД для первого сохранённого результата. Другой результат того же окна регистрируется как конфликт. |
| Side output `anomalies` | `device_id, event_id, sensor, event_time, value, threshold, direction, profile_version, detected_at`. Ключ `(device_id, event_id, sensor)`. `detected_at` берётся из processing time и может измениться при replay. |
| Side output `rejected-events` | `STRING` с JSON [Rejected Sensor Record v1](../contracts/rejected-event-v1.schema.json). Сверяется по `(topic, partition, offset)` исходной записи. |

Внутренний checkpoint согласует позиции Kafka с MapState и зарегистрированными таймерами. При восстановлении runtime watermark вычисляется заново. Старое событие с ранее неизвестным ID может повторно открыть очищенное окно до восстановления cutoff. Processing-time TTL продолжает истекать во время простоя. Kafka sink отклонений работает с `AT_LEAST_ONCE`, поэтому replay может повторить отклонения и аналитические выходы. [Гарантии восстановления](FLINK_RECOVERY.md#watermark-ttl-и-доставка).

## Наблюдаемость

| REST vertex | Идентификаторы метрик в subtask |
| --- | --- |
| `validate-records` | `validate-records.received_total`, `.valid_total`, `.invalid_total`, `.reject_<reason>_total`. |
| `process-telemetry` | `currentInputWatermark`, `process-telemetry.accepted_total`, `.duplicate_total`, `.too_late_total`, `.anomaly_events_total`, `.anomaly_records_total`, `.latest_updates_total`, `.base_buckets_created_total`. |
| `window-metrics` | `window-metrics.tumbling_windows_total`, `.sliding_windows_total`, `.event_time_timers_total`, `.base_buckets_removed_total`. |

`window-metrics` получает одну компактную запись с признаками эмиссии и удаления на callback таймера. Отдельная обработка в `map` публикует счётчики REST и при простое входа. На запуске с нуля разница между созданными и удалёнными аккумуляторами в согласованном снимке даёт число активных базовых интервалов. После восстановления счётчики вновь относятся к попытке и могут отражать удаление созданных в предыдущей попытке интервалов. Обход state для метрики отсутствует. Тестовая трассировка дополнительно проверяет чтение после удаления и сверяет timestamp финализации каждого удалённого интервала. Метрики отражают одну попытку выполнения и число эмитированных результатов, сохранённые результаты сверяются запросами к PostgreSQL.
