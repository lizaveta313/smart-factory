# Восстановление и масштабирование Flink

Штатный граф `smart-factory-streaming` использует `HashMapStateBackend` и файловое хранилище Flink в общем Compose volume `flink-state`. Позиции Kafka, оба `MapState` и event-time timers входят в согласованный снимок.

## Конфигурация

| Переменная | Значение по умолчанию |
| --- | --- |
| `FLINK_CHECKPOINT_INTERVAL_MS` | 5000 мс |
| `FLINK_CHECKPOINT_TIMEOUT_MS` | 60000 мс |
| `FLINK_CHECKPOINT_MIN_PAUSE_MS` | 1000 мс |
| `FLINK_TOLERABLE_CHECKPOINT_FAILURES` | 0 последовательных сбоев, учитываемых политикой Flink |
| `FLINK_CHECKPOINT_RETAINED_COUNT` | 2 завершённых checkpoints на активный job |
| `FLINK_CHECKPOINT_DIR` | `file:///var/lib/flink/checkpoints` |
| `FLINK_SAVEPOINT_DIR` | `file:///var/lib/flink/savepoints` |
| `FLINK_RESTART_ATTEMPTS` | 3 автоматических попытки в пределах job |
| `FLINK_RESTART_DELAY_MS` | 5000 мс |
| `FLINK_PARALLELISM` / `FLINK_MAX_PARALLELISM` | 2 / 128 |
| `FLINK_TASKMANAGERS` / `FLINK_TASK_SLOTS` | 1 / 2 slots на TaskManager |

Compose передаёт переменные из окружения и `.env`. Если значения отсутствуют, defaults применяет `RecoveryConfig`. Entry point обоих Flink-сервисов под пользователем `flink` создаёт каталоги в общем томе, проверяет права и добавляет пути и retention в `config.yaml`. Для изменения путей или retention остановите job управляемо и пересоздайте Flink-сервисы с тем же томом. PyFlink задаёт интервал, timeout, min pause, tolerable failures и fixed-delay strategy через `Configuration`. `config/flink.yaml` фиксирует `EXACTLY_ONCE`, файловое хранилище, один одновременный aligned checkpoint и `RETAIN_ON_CANCELLATION`. Порог записи state inline равен нулю, чтобы непустые части состояния были видны как файлы учебного стенда. TTL остаётся 120 с, out-of-orderness 5 с, интервал watermark 200 мс, idleness 15 с и Python state cache выключен. [Checkpointing Flink 1.20.6](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/), [параметры Flink 1.20.6](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/config/).

Flink учитывает в лимите tolerable failures, в частности, истечение checkpoint и ошибки асинхронного snapshot. Некоторые отмены checkpoints учитываются в REST history и имеют отдельные правила failover. При исчерпании restart attempts Flink переводит job в `FAILED`. [Restart strategies](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/task_failure_recovery/).

## Fresh start, сохранение и restore

```bash
docker compose up -d --build --wait --wait-timeout 180 kafka jobmanager taskmanager
bash scripts/submit_flink.sh
bash scripts/flinkctl.sh list
bash scripts/flinkctl.sh status
bash scripts/flinkctl.sh checkpoints
```

`submit_flink.sh` делегирует команду `flinkctl.sh fresh`. Fresh начинает чтение с earliest доступного offset по каждой партиции и может повторить обработку всего сохранившегося журнала. Перед подачей обе команды проверяют Kafka-топики, PostgreSQL, миграции, каталог, версию Flink, доступные slots и отсутствие активного задания с именем сервиса. Блокировка внутри JobManager сериализует вызовы подачи. При нескольких кандидатах команды просмотра требуют явный ID. Для Compose-параметров используйте форму `bash scripts/flinkctl.sh -p PROJECT -- status`.

```bash
bash scripts/flinkctl.sh savepoint "$FLINK_JOB_ID"
bash scripts/flinkctl.sh stop "$FLINK_JOB_ID"
bash scripts/flinkctl.sh restore "$SNAPSHOT_URI" --parallelism 2
```

`savepoint` ждёт завершения асинхронной REST-операции и возвращает точный URI канонического снимка. Job продолжает обработку. `stop` возвращает путь после stop-with-savepoint и статуса `FINISHED`. Используйте URI, возвращённый `stop`, для планового возобновления. Команда останавливает без drain, сохраняя открытые окна и таймеры. Drain поднимает watermark до максимума перед снимком, вызывая финализацию ожидающих окон. [CLI Flink](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/cli/), [Savepoints](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/).

`restore` принимает URI директории savepoint или externalized checkpoint, либо путь к его `_metadata` внутри `/var/lib/flink`. Используется `--claimMode no_claim`. При отсутствующем metadata, несовместимом состоянии или терминальном статусе контроллер возвращает ненулевой код. REST проверяет все subtasks `RUNNING` и путь в `latest.restored.external_path`. Kafka source продолжает с позиций в снимке. Kafka group commits полезны для измерения lag, а позиции для восстановления берутся из Flink state. Нужен прежний входной топик и его доступный журнал. [Externalized checkpoints](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/checkpoints/), [Kafka source fault tolerance](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/#fault-tolerance).

`bash scripts/flinkctl.sh cancel "$FLINK_JOB_ID"` требует явный ID Smart Factory job и ждёт `CANCELED`. Для восстановления выберите сохранённый путь из `checkpoints`. Flink может удалить более старые checkpoints по мере завершения новых. Команда cancel сохраняет последние доступные externalized checkpoints в соответствии с политикой retention.

## Отказ TaskManager и изменение parallelism

```mermaid
flowchart LR
    A["Job p=2, один TaskManager"] --> B["Успешный checkpoint, volume flink-state"]
    B --> C["Отказ TaskManager"]
    C --> D["Тот же job ID, восстановление из последнего checkpoint"]
    D --> E["Повтор чтения после позиции из снимка"]
    A --> F["Stop-with-savepoint без drain"]
    F --> G["Два TaskManager, четыре свободных slots"]
    G --> H["Новый job p=4, восстановление и перенос key groups"]
    H --> I["Новый savepoint и restore с p=1"]
```

```bash
bash scripts/flinkctl.sh stop "$FLINK_JOB_ID"
docker compose up -d --no-deps --no-recreate --scale taskmanager=2 taskmanager
curl --max-time 5 http://127.0.0.1:8081/overview
bash scripts/flinkctl.sh restore "$STOP_SAVEPOINT_URI" --parallelism 4
```

Дождитесь двух TaskManager и четырёх свободных slots перед restore. Для перехода на 1 повторите stop и restore с новым URI и `--parallelism 1`. При восстановлении Flink распределяет key groups с тем же `maxParallelism=128`. Сохраняйте совместимый граф, UID `stage5b-process-telemetry-v1`, ключ `device_id`, дескрипторы `seen-event-ids-v1`, `base-10s-accumulators-v1` и сериализаторы. Совместимость с новым графом проверяется отдельно при смене операторов или sinks. [Keyed state и key groups](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/stateful-stream-processing/).

| Отказ | Граница восстановления |
| --- | --- |
| TaskManager | Живой JobManager восстанавливает тот же job из последнего завершённого checkpoint при достаточных slots. |
| JobManager или весь Compose | Сессионный кластер без HA. Поднимите JobManager и TaskManager с прежним volume и явно подайте новый job из выбранного снимка. |
| Потеря тома или хоста | Локальный volume привязан к одному хосту. Потеря тома может уничтожить оба типа снимков. Для восстановления нужен отдельно сохранённый пригодный снимок и журнал Kafka. |

## Watermark, TTL и доставка

- `MapState` дедупликации хранит исходное processing time обновления. TTL продолжает истекать во время простоя. При чтении дубля срок жизни сохраняется. ID с истёкшим TTL проходит текущую классификацию заново.
- Восстановленные event-time timers ожидают актуального watermark. Runtime watermark после перезапуска вновь вычисляется из поступающих событий. До продвижения входов и срабатывания idleness происходит временное изменение cutoff для `too_late`. Ранее очищенный интервал может открыться снова при поступлении старой записи с новым ID. При сопоставлении replay учитывайте логический ключ окна и фактическую попытку. [State TTL](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/state/#state-time-to-live-ttl), [Watermarks и idleness](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/event-time/generating_watermarks/).
- `EXACTLY_ONCE` относится к снимку внутреннего состояния и Kafka offsets. После rollback записи за границей снимка могут заново вызвать выходы. `KafkaSink AT_LEAST_ONCE` допускает повтор rejected по одному исходному `(topic, partition, offset)`. Аналитические результаты идут в JDBC sinks с at-least-once. После сбоя могут повториться независимые записи в PostgreSQL. Ключи и условия записи сохраняют latest, первый результат аномалии и каноническое окно. Частичное окно, доставленное первым после сбоя, может стать каноническим. [Политика записи](POSTGRESQL.md#правила-записи).

## Диагностика и хранение снимков

`status` возвращает JSON со state, slots, parallelism, attempts и собранными watermark. Flink REST `/jobs/<id>/checkpoints` сообщает counts, последний завершённый и восстановленный checkpoints, историю и сообщения ошибок. `/checkpoints/config` показывает фактический backend и режим. Для деталей используется `/jobs/<id>/checkpoints/details/<checkpoint-id>/subtasks/<vertex-id>`, где доступны показанные Flink задержки старта и alignment. `numRestarts` относится к job ID, `attempt` к subtask, а Python counters к текущей попытке. [Flink REST API 1.20.6](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/rest_api/).

```bash
bash scripts/flinkctl.sh status "$FLINK_JOB_ID" > flink-status.json
bash scripts/flinkctl.sh checkpoints "$FLINK_JOB_ID" > flink-checkpoints.json
docker compose logs --no-color jobmanager taskmanager > flink-processes.log
```

Снимайте диагностику до отмены job и удаления контейнеров. Путь checkpoint обычно имеет форму `file:/var/lib/flink/checkpoints/<job-id>/chk-<n>`. Savepoints остаются до явного удаления. Перед очисткой проверьте все активные jobs, их источники restore и журналы плановых остановок. Для snapshot, использованного с `NO_CLAIM`, дождитесь первого нового завершённого checkpoint, подтвердите отсутствие других ссылок и сохраните нужные точки восстановления. Для savepoint используйте поддерживаемый Flink disposal только для выбранного подтверждённого URI. Для retired checkpoints сверяйте весь каталог завершённого job, включая `shared` и `taskowned`. Удаляйте его вручную после проверки всех потребителей и резервных копий. Работающий Flink сам управляет retention своих checkpoints. [Очистка savepoints](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/#disposing-savepoints).

## Переход на JDBC и отказ PostgreSQL

Для пустой PostgreSQL используйте штатный `fresh`, чтобы прочитать доступную часть Kafka с earliest offsets. Snapshot Flink содержит позиции Kafka и внутреннее состояние, включая открытые окна. Закрытые результаты из технических sinks автоматически в PostgreSQL не появятся.

После временной недоступности PostgreSQL дождитесь готовности БД и проверьте состояние job и checkpoints. Sink сообщает ошибку записи после JDBC retries, затем действует бюджет рестартов Flink. При состоянии `FAILED` проверьте сохранённый checkpoint и подайте `flinkctl.sh restore <snapshot-uri>` после восстановления БД. Проверяйте строки по логическим ключам и счётчик конфликтов. Новый успешный checkpoint подтверждает продвижение за точку restore.
