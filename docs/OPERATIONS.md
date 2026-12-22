# Запуск и эксплуатация

## Подготовка

Запустите Docker Engine, откройте терминал и Chromium или Chrome. Для базового стенда ориентир — 4 CPU, 6 ГиБ RAM и 10 ГиБ свободного диска Docker.  Перейдите в корень полученного проекта:

```bash
docker info --format '{{.ServerVersion}}'
docker compose version
```

Для новой копии выполните `cp .env.example .env` и задайте собственные локальные пароли владельца и reader. Для существующего проекта используйте его `.env`. Для нескольких независимых стендов задавайте разные `COMPOSE_PROJECT_NAME` и непересекающиеся loopback-порты. В нём должны быть `POSTGRES_PASSWORD` для уже созданного тома, отдельные `POSTGRES_READER_USER` и `POSTGRES_READER_PASSWORD`, `DEVICE_COUNT=20`, `EVENTS_PER_SECOND=100`, `API_BASE_URL=http://backend:8000`, `FLINK_PARALLELISM=2`, `FLINK_TASKMANAGERS=1`, `FLINK_TASK_SLOTS=2`. Пароль владельца должен соответствовать действующему тому PostgreSQL. Для чистого проекта исходный шаблон — `.env.example`.

Проверить наличие учётных данных без вывода паролей можно так:

```bash
awk -F= '/^(POSTGRES_READER_USER|DEVICE_COUNT|EVENTS_PER_SECOND|API_BASE_URL|FLINK_PARALLELISM|FLINK_TASKMANAGERS|FLINK_TASK_SLOTS)=/{print} /^POSTGRES_(PASSWORD|READER_PASSWORD)=/{print $1, length(substr($0,index($0,"=")+1))?"set":"missing"}' .env
```

## Запуск

```bash
bash scripts/start_demo.sh
```

Ожидайте сообщение `Flink job ... is RUNNING, checkpoint ... completed.`, затем `Dashboard can read FastAPI readiness and Overview.` и три адреса. При первой сборке и на другой машине время зависит от кэша, сети и ресурсов. Для первых окон после начала подачи подождите 10–20 с, дальнейшая история накопится при продолжающемся потоке.

- Dashboard — <http://127.0.0.1:8501>
- FastAPI Swagger — <http://127.0.0.1:8000/docs>
- Flink UI — <http://127.0.0.1:8081>

## Проверка готовности и потока

```bash
docker compose --profile kafka --profile persistence --profile apps ps -a
curl -fsS http://127.0.0.1:8000/health/live
curl -fsS http://127.0.0.1:8000/health/ready
curl -fsS http://127.0.0.1:8501/_stcore/health
docker compose --profile kafka logs --tail=3 kafka-producer
bash scripts/flinkctl.sh list
bash scripts/flinkctl.sh checkpoints | python3 -c 'import json,sys; c=json.load(sys.stdin)["latest"]["completed"]; print(c["id"],c["status"])'
curl -fsS http://127.0.0.1:8000/api/v1/overview
curl -fsS http://127.0.0.1:8000/api/v1/equipment/compressor-001
curl -fsS http://127.0.0.1:8000/api/v1/streaming/metrics
```

Ожидаемые результаты:

- Kafka, PostgreSQL, JobManager, TaskManager, backend, Dashboard, retention и producer работают, одноразовые init-сервисы могут иметь `Exited (0)`.
- API liveness и readiness отвечают HTTP 200 с `status: ok`, Streamlit возвращает `ok`.
- В журнале producer увеличиваются `generated_total` и `acknowledged_total`, скорость около 100 событий/с. `failed_total` и `unknown_total` в контрольных наблюдениях равнялись нулю.
- Flink показывает один `smart-factory-streaming` в `RUNNING`, занятые slots. Последний checkpoint — `COMPLETED`.
- Запрос Overview возвращает 20 известных и 20 активных устройств. `finalized_events` и `anomaly_count` меняются при работе. У компрессора заполнены `latest.event_id`, UTC-время и показания. При повторном запросе через несколько секунд значения могут обновиться.
- У метрик `flink_status` и `database_status` равны `ok`. Ноль pending означает отсутствие непрочитанных записей в снимке. Некоторые ещё не зарегистрированные счётчики имеют `null`, в интерфейсе это «—».

## Остановка и восстановление

Остановите генерацию, найдите ID job и получите stop-with-savepoint:

```bash
docker compose --profile kafka stop kafka-producer
FLINK_JOB_ID=$(bash scripts/flinkctl.sh status | python3 -c 'import json,sys; print(json.load(sys.stdin)["job_id"])')
mkdir -p .local-data
set -o pipefail
bash scripts/flinkctl.sh stop "$FLINK_JOB_ID" | tee .local-data/savepoint.json
```

Дождитесь `FINISHED` и `path`. После успешного снимка остановите контейнеры, сохраняя данные:

```bash
docker compose --profile kafka --profile persistence --profile apps stop
```

Для возобновления из сохранённого снимка:

```bash
SNAPSHOT_URI=$(python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["state"]=="FINISHED"; print(d["path"])' < .local-data/savepoint.json)
bash scripts/start_demo.sh --restore "$SNAPSHOT_URI"
```

Дождитесь нового RUNNING job, завершённого checkpoint и актуальных latest по командам проверки готовности. Используйте тот же Compose-проект, параметры и тома. При ошибке savepoint оставьте кластер и данные доступными для диагностики.

## Диагностика недоступности

Сначала проверьте `/health/live`, `/health/ready` и журнал backend:

```bash
curl -i http://127.0.0.1:8000/health/live
curl -i http://127.0.0.1:8000/health/ready
docker compose --profile apps logs --tail=30 backend
```

Если liveness даёт 200, а readiness 503, проверьте пару reader в `.env` в разделе подготовки и сообщение backend. При обнаружении отсутствующей роли или устаревшей конфигурации backend, после согласования изменения учётных данных выполните штатную настройку reader в существующей БД и пересоздайте только backend:

```bash
docker compose --profile persistence run --no-deps --rm -T database-init
docker compose --profile apps up -d --no-deps --force-recreate --no-build --wait --wait-timeout 60 backend
bash scripts/start_demo.sh
```

У существующего тома PostgreSQL должны быть действующие учётные данные владельца, каталог и прежняя конфигурация. Проверьте readiness и откройте Dashboard. При HTTP 503 после этих шагов сохраните Request ID и журналы для диагностики. Все данные и volumes остаются на месте.


## Контейнеры

| Сервис | Назначение | Проверка готовности |
| --- | --- | --- |
| `kafka` | Одноузловой KRaft broker/controller. PLAINTEXT внутри Docker, один брокер, RF и min ISR равны 1, авто-создание топиков выключено. | `kafka-topics.sh --list` через bootstrap listener. |
| `postgres` | PostgreSQL с постоянным хранилищем и UTC. База, роль и пароль берутся из `.env` при инициализации тома. | Аутентифицированный `SELECT 1` по TCP. |
| `database-init` | Одноразовый сервис профиля `persistence`. Применяет миграции и проверяет каталог. | Выход 0 только после успешной проверки. |
| `database-retention` | Сервис профиля `persistence`. Чистит историю PostgreSQL после успешной инициализации. | Логи количества удалённых строк, времени и cutoff. |
| `jobmanager` | Сессионный кластер Flink и REST API. Собирает общий образ Flink для кластера и подачи job. | REST `/overview` с проверкой версии. |
| `taskmanager` | Обработчик Flink в том же образе. Стартует после готовности JobManager. | Собственный ID присутствует среди зарегистрированных TaskManager по REST. |
| `backend` | Профиль `apps`. FastAPI читает PostgreSQL под reader, опрашивает Flink REST и предоставляет Swagger UI и восемь GET-маршрутов. | Реальный HTTP-запрос к liveness. |
| `dashboard` | Профиль `apps`. Streamlit показывает Overview, Equipment Monitoring, Anomaly Alerts, Streaming Metrics и общую диагностику. [Запуск dashboard](../dashboard/README.md). | Встроенный HTTP endpoint `/_stcore/health`. |
| `producer` | Профиль `tooling`. Симулятор с явными аргументами CLI. | Команда по умолчанию выводит версию `confluent-kafka` и завершается. |
| `kafka-init` | Профиль `kafka`. Создаёт отсутствующие топики и проверяет настройки. | Старт после `service_healthy` у Kafka. Завершается с кодом 0 после проверки контракта. |
| `kafka-producer` | Профиль `kafka`. Тот же образ producer, команда по умолчанию `--sink kafka`. | Запускается после `service_completed_successfully` у `kafka-init`. |

Оба Flink-процесса работают в foreground и запускаются из одного образа. Подача контрольного задания выполняется командой `flink run` в JobManager. Общий интерпретатор Python находится в `/opt/flink-python/bin/python`. Docker передаёт сигналы через init для Kafka, Flink, FastAPI и Streamlit. PostgreSQL использует штатный entrypoint образа.

## Сети и хранилища

`factory` — внутренняя сеть Kafka, PostgreSQL и Flink. Брокер объявляет `kafka:9092`, контроллер слушает 9093 внутри сети. PostgreSQL доступен как `postgres:5432`. Внешнего проброса этих портов нет. Для HTTP-интерфейсов предусмотрена сеть `interfaces`. JobManager подключён к обеим сетям. FastAPI подключён к обеим сетям, Streamlit использует сеть интерфейсов. Порты опубликованы на IPv4 loopback хоста.

| Volume | Путь в контейнере | Содержимое |
| --- | --- | --- |
| `kafka-data` | `/var/lib/kafka/data` | KRaft metadata log и данные брокера. |
| `kafka-secrets`, `kafka-config` | `/etc/kafka/secrets`, `/mnt/shared/config` | Именованные служебные тома для путей, объявленных в образе Kafka. |
| `postgres-data` | `/var/lib/postgresql/data` | Каталог данных PostgreSQL. |
| `flink-state` | `/var/lib/flink` | Общие каталоги `checkpoints/` и `savepoints/`, доступные JobManager и TaskManager. |

`docker compose stop` останавливает контейнеры. `docker compose down` удаляет контейнеры и сети проекта и сохраняет именованные тома. Переменные `POSTGRES_USER`, `POSTGRES_DB` и `POSTGRES_PASSWORD` задают начальное состояние пустого тома. Для уже созданной БД изменения выполняются средствами PostgreSQL. Инфраструктурный smoke-тест проверяет сохранность записей и доступность общего тома после restart. Flink сохраняет файловые checkpoints и savepoints в общем томе. Порядок восстановления задания и правила очистки описаны в [FLINK_RECOVERY.md](FLINK_RECOVERY.md).

## Ресурсы и масштабирование

Базовые настройки дают 1 TaskManager, 2 slots и parallelism 2. Kafka получает JVM heap 512 МиБ. Flink process memory составляет 1024 МиБ для JobManager и 1728 МиБ для каждого TaskManager. Это параметры JVM и процессов Flink. Потребление Python workers, PostgreSQL, API и UI учитывайте отдельно. Для базового стенда удобно выделить Docker 4 CPU, 6 ГиБ RAM и 10 ГиБ доступного диска с запасом под слои и кэш сборки. Версии и архитектуры образов описаны в [технических характеристиках](TECH_STACK.md).

Число TaskManager и slots задаётся через `FLINK_TASKMANAGERS` и `FLINK_TASK_SLOTS`, параллелизм через `FLINK_PARALLELISM`. Команды ниже настраивают 2 TaskManager по 2 slots и параллелизм 4 для остановленного Flink-стенда. Для работающего job сначала получите stop-with-savepoint и используйте [процедуру rescaling](FLINK_RECOVERY.md#отказ-taskmanager-и-изменение-parallelism).

```bash
FLINK_TASKMANAGERS=2 FLINK_TASK_SLOTS=2 FLINK_PARALLELISM=4 \
  docker compose up -d --wait --wait-timeout 180 jobmanager taskmanager
curl --max-time 5 http://127.0.0.1:8081/overview
```

Суммарное число slots должно покрывать параллелизм. В активном кластере часть slots занята заданиями. Для проверки базовой конфигурации верните значения из `.env.example`.

Инфраструктура использует блоки PostgreSQL, ресурсов и портов из `.env.example`. Сервисы симулятора используют общий блок настроек генерации и Kafka producer. Профиль `persistence` добавляет `database-init` и `database-retention` в сеть `factory`. `postgres-data` сохраняется при обновлении схемы. [Интеграция PostgreSQL](POSTGRESQL.md). Профиль `kafka` включает инициализацию топиков и live-публикацию. Для запуска одной инициализации заранее дождитесь готовности Kafka и выполните `docker compose run --rm --no-deps -T kafka-init`. Для `kafka-producer` политика остановки даёт 50 с на обработку SIGTERM, дренирование и Kafka flush. См. [интеграцию с Kafka](STREAM_PROCESSING.md#kafka).



[Управление Flink и rescaling](FLINK_RECOVERY.md) · [Хранение и миграции PostgreSQL](POSTGRESQL.md).

## Проверка в Chromium

Для целевой Docker/браузерной интеграции установите основной тестовый lock-файл по README. Дополнительно нужны версии Playwright 1.60.0, Greenlet 3.5.6 и Pyee 13.0.1; `typing-extensions` уже закреплён в основном lock-файле.

```bash
.venv/bin/python -m pip install --no-deps playwright==1.60.0 greenlet==3.5.6 pyee==13.0.1
.venv/bin/python -m playwright install chromium
export DASHBOARD_TEST_PROJECT="smart-factory-stage8c-$(.venv/bin/python -c 'from uuid import uuid4; print(uuid4().hex[:12])')"
export DASHBOARD_ARTIFACT_DIR="$PWD/artifacts/dashboard-test"
RUN_DASHBOARD_DOCKER_TESTS=1 RUN_STAGE8C_DOCKER_TESTS=1   .venv/bin/python -m pytest -q -s tests/integration/test_dashboard_docker.py
```

Тест создаёт изолированный Compose-проект с динамическими loopback-портами, проверяет 1 000 событий, SQL-окна, четыре страницы, фильтры, обновление и недоступность источников. В окружении с занятым пулом Docker можно передать `COMPOSE_FILE` с основным Compose и локальным overlay, задающим две свободные подсети. После завершения удалите только ресурсы собственного тестового проекта:

```bash
docker compose --env-file .env.example -p "$DASHBOARD_TEST_PROJECT"   --profile kafka --profile persistence --profile apps down -v
```

Результаты теста сохраняются в игнорируемом `artifacts/`.
