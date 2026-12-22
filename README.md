# Smart Factory

Учебный проект по дисциплине «Потоковая обработка данных». Система принимает промышленную IoT-телеметрию, обрабатывает её в реальном времени и помогает наблюдать за состоянием оборудования, анализировать историю показаний и обнаруживать отклонения.

Симулятор воспроизводит пять типов оборудования с настраиваемой интенсивностью потока, аномалиями и задержками событий. Flink валидирует и дедуплицирует события, рассчитывает оконные агрегаты, обнаруживает выход за пороги. Панель мониторинга показывает результаты и состояние обработки.

## Архитектура

![Поток IoT-телеметрии через Kafka, Flink, PostgreSQL и FastAPI к Streamlit, включая DLQ, состояние и метрики](docs/images/pipeline.svg)

| Уровень | Технологии |
| --- | --- |
| Генерация и доставка | Python 3.11, Apache Kafka 3.9.2 (KRaft) |
| Потоковая обработка | Apache Flink / PyFlink 1.20.6 |
| Хранение | PostgreSQL 16.16, JDBC |
| API и визуализация | FastAPI 0.135.1, Streamlit 1.55.0, Plotly 6.6.0 |
| Развёртывание и тесты | Docker Compose, Pytest, Chromium |

[Архитектура](docs/ARCHITECTURE.md) · [Модель данных](docs/DATA_MODEL.md) · [Версии зависимостей](docs/TECH_STACK.md)

## Dashboard

- **Обзор** — каталог, активность, события в закрытых окнах и аномалии.
- **Оборудование** — свежие показания, пороги и графики минимума, среднего и максимума.
- **Аномалии** — фильтруемый журнал отклонений и их распределение.
- **Метрики потока** — состояние Flink, счётчики, Kafka pending, контрольные точки и задержка записи PostgreSQL.

![Обзор с реальными данными каталога, активными устройствами и оконными агрегатами](docs/images/dashboard-ru/overview.png)

<details>
<summary>Другие страницы Dashboard</summary>

![Показания компрессора, рабочие пороги и скользящий график температуры](docs/images/dashboard-ru/equipment-monitoring.png)

![Отфильтрованный журнал аномалий с фактическими значениями и порогами](docs/images/dashboard-ru/anomaly-alerts.png)

![Работающее задание Flink, скорость приёма, слоты, контрольные точки и задержка записи](docs/images/dashboard-ru/streaming-metrics.png)

</details>

Снимки сделаны в Chromium на работающем изолированном стенде с синтетической телеметрией. [Руководство по интерфейсу](dashboard/README.md)

## Быстрый запуск

Нужны Docker с Compose и BuildKit, Bash, браузер и `curl`. Ориентир для Docker — 4 CPU, 6 ГиБ RAM и 10 ГиБ свободного диска. Первой сборке нужен доступ к репозиториям зависимостей и образов.

В корне полученного проекта создайте локальный файл настроек.

```bash
cp .env.example .env
```

В `.env` замените демонстрационные пароли `POSTGRES_PASSWORD` и `POSTGRES_READER_PASSWORD` собственными значениями, сохраните отдельный логин `POSTGRES_READER_USER`. Если на машине уже существует другой стенд Smart Factory, задайте уникальный `COMPOSE_PROJECT_NAME` и свободные `FLINK_UI_PORT`, `BACKEND_PORT`, `DASHBOARD_PORT` в новом `.env`.

```bash
bash scripts/start_demo.sh
```

Скрипт инициализирует Kafka и PostgreSQL, ждёт работающий Flink job и завершённый checkpoint, проверяет API из Dashboard и запускает симулятор (100 событий/с). Первая сборка и время запуска зависят от окружения и доступности репозиториев.

| Интерфейс | Адрес по умолчанию |
| --- | --- |
| Dashboard | <http://127.0.0.1:8501> |
| FastAPI / Swagger | <http://127.0.0.1:8000/docs> |
| Flink UI | <http://127.0.0.1:8081> |

```bash
curl -fsS http://127.0.0.1:8000/health/ready
curl -fsS http://127.0.0.1:8501/_stcore/health
```

Откройте «Обзор» и дождитесь появления данных. Повторный запуск в том же работающем проекте использует действующий job. Для штатного завершения сначала остановите producer, сохраните savepoint через `scripts/flinkctl.sh stop "$FLINK_JOB_ID"`, затем остановите контейнеры с сохранением томов. `bash scripts/start_demo.sh --restore "$SNAPSHOT_URI"` возобновляет job из сохранённого снимка. Точные команды и диагностика приведены в [инструкции запуска и остановки](docs/OPERATIONS.md).

## REST API

API чтения предоставляет `/health/live`, `/health/ready` и ресурсы `/api/v1/overview`, `/api/v1/equipment`, `/api/v1/equipment/{device_id}`, `/api/v1/aggregates`, `/api/v1/anomalies`, `/api/v1/streaming/metrics`. [Контракты, интервалы UTC и фильтры](docs/API.md).

## Документация

| Раздел | Содержание |
| --- | --- |
| [producer/](producer/) · [processor/](processor/) · [database/](database/) | Симулятор, обработка, хранение |
| [backend/](backend/) · [dashboard/](dashboard/) | REST и панель мониторинга |
| [contracts/](contracts/) · [config/](config/) · [scripts/](scripts/) | Контракты, конфигурация, команды |
| [tests/](tests/) · [benchmarks/](benchmarks/) | Проверки и инструменты экспериментов |
| [docs/](docs/) | [Потоковая обработка](docs/STREAM_PROCESSING.md), [эксплуатация](docs/OPERATIONS.md), [демонстрация](docs/DEMO.md), [benchmark](docs/BENCHMARKS.md) |
