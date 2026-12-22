# Технологии и совместимость

Версии образов и библиотек закреплены в Dockerfile, Compose и lock-файлах. Источники совместимости приведены ниже.

## Образы и Flink-коннекторы

| Компонент | Версия / образ | Основание выбора и источник |
| --- | --- | --- |
| Python | CPython **3.11.18**, `python:3.11.18-slim-bookworm` для Simulator, API и UI | Python 3.11 входит в матрицу PyFlink 1.20. Официальный glibc-образ в реестре Docker Official Images. [Python 3.11.18](https://www.python.org/downloads/release/python-31118/), [manifest Python](https://github.com/docker-library/official-images/blob/master/library/python) |
| Java для Flink | **11**, из `flink:1.20.6-scala_2.12-java11` | Java 11 рекомендована веткой Flink 1.20. Проверена Temurin **11.0.33.1+1**. Архив Java и дистрибутив Flink берутся из зафиксированного образа. [Java compatibility](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/java_compatibility/), [manifest Flink](https://github.com/docker-library/official-images/blob/master/library/flink) |
| Flink / PyFlink | **1.20.6**, Scala **2.12**, `apache-flink==1.20.6` | Один patch-level для Python API и JVM runtime. Ветка 1.20 имеет матрицу выбранных Kafka и JDBC коннекторов. [Flink 1.20.6](https://flink.apache.org/2026/12/05/apache-flink-1.20.6-release-announcement/), [PyFlink](https://pypi.org/project/apache-flink/1.20.6/) |
| Kafka | **3.9.2**, `apache/kafka:3.9.2`, JVM-образ с Java **21** | KRaft. В проверенном arm64 образе брокера установлена Temurin **21.0.10+7-LTS**. [Релизы Kafka](https://kafka.apache.org/downloads/), [Dockerfile Kafka](https://raw.githubusercontent.com/apache/kafka/3.9.2/docker/jvm/Dockerfile), [Java Kafka 3.9](https://kafka.apache.org/39/operations/java-version/) |
| Flink Kafka connector | `org.apache.flink:flink-sql-connector-kafka:3.4.0-1.20` | Единый shaded JAR для Table raw source и KafkaSink. Встроенный Java-клиент Kafka **3.4.0**. [Матрица Apache Flink](https://flink.apache.org/downloads/#apache-flink-connectors), [POM релиза](https://raw.githubusercontent.com/apache/flink-connector-kafka/v3.4.0/pom.xml), [шэйдинг JAR](https://raw.githubusercontent.com/apache/flink-connector-kafka/v3.4.0/flink-sql-connector-kafka/pom.xml) |
| Flink JDBC connector | `org.apache.flink:flink-connector-jdbc:3.4.0-1.20` | Flink 1.20.x и Java `JdbcSink.sink` через узкий PyFlink-мост к `RowJdbcOutputFormat`. Connector работает в режиме at-least-once. [Документация JDBC](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/jdbc/), [Maven Central](https://central.sonatype.com/artifact/org.apache.flink/flink-connector-jdbc/3.4.0-1.20) |
| Драйвер PostgreSQL | `org.postgresql:postgresql:42.7.15` | pgJDBC для JVM Flink. Документация заявляет поддержку Java 8+ и PostgreSQL 8.4+. [pgJDBC download](https://jdbc.postgresql.org/download/), [релиз драйвера](https://jdbc.postgresql.org/changelogs/2026-11-23-42.7.15-release/) |
| PostgreSQL | **16.16**, `postgres:16.16-bookworm` | Поддерживаемая ветка 16, `jsonb`, условные upsert и индексы. [Релиз PostgreSQL](https://www.postgresql.org/docs/release/16.16/), [manifest PostgreSQL](https://github.com/docker-library/official-images/blob/master/library/postgres), [INSERT](https://www.postgresql.org/docs/16/sql-insert.html) |
| Docker Engine / Compose | **29.5.2** / **5.1.4** на Docker Desktop **4.76.0** | Версии среды измерены на Mac. Compose использует healthchecks, условия запуска и масштабирование. [Релизы Engine](https://docs.docker.com/engine/release-notes/29/), [порядок запуска](https://docs.docker.com/compose/how-tos/startup-order/) |

## Python-библиотеки и CI

У каждого сервиса свой `requirements.in` и `requirements.lock`. Lock-файлы содержат точные транзитивные версии и SHA-256 артефактов. Разрешения для Linux arm64 и amd64 с glibc 2.36 и CPython 3.11.18 совпали. В Docker сборка выполняет `pip install --require-hashes` и `pip check`. Технический тест на macOS использовал отдельно разрешённый временный lock.

| Компонент | Версия | Назначение и источник |
| --- | --- | --- |
| confluent-kafka | **2.13.2** | Асинхронный producer, Admin API для топиков и consumer для диагностики по offsets. [Релиз](https://pypi.org/project/confluent-kafka/2.13.2/), [идемпотентность и партиционирование librdkafka](https://github.com/confluentinc/librdkafka/blob/v2.13.2/CONFIGURATION.md) |
| jsonschema | **4.26.0** | Проверка JSON Schema 2020-12 в тестах симулятора. `FormatChecker` включает UUID и проверку календарной даты UTC на стандартной библиотеке. Flink использует форматную проверку и десятичный разбор показаний в Python worker. [Механизм проверки форматов](https://python-jsonschema.readthedocs.io/en/v4.26.0/validate/#validating-formats) |
| FastAPI / Pydantic / Uvicorn | **0.135.1** / **2.12.5** / **0.41.0** | Типизированные контракты, OpenAPI и ASGI-сервер. [FastAPI](https://pypi.org/project/fastapi/0.135.1/), [Pydantic](https://pypi.org/project/pydantic/2.12.5/), [Uvicorn](https://pypi.org/project/uvicorn/0.41.0/) |
| psycopg с extra `binary` | **3.3.3** | Применяется для миграций, настройки каталога, preflight и обслуживания. В FastAPI выполняет асинхронное чтение под reader. [Релиз](https://pypi.org/project/psycopg/3.3.3/) |
| psycopg-pool | **3.3.3** | Асинхронный пул Psycopg. Колесо `py3-none-any` поддерживает Python 3.11, его транзитивный `typing-extensions` уже закреплён. Совместимость с Psycopg 3.3.3 проверена сборкой и реальным SQL через пул. [Релиз](https://pypi.org/project/psycopg-pool/3.3.3/), [документация пула](https://www.psycopg.org/psycopg3/docs/advanced/pool.html) |
| HTTPX | **0.28.1** | Запросы к Flink REST и FastAPI, проверка HTTP-контрактов. В dashboard используется пул с ограниченными таймаутами. [Релиз](https://pypi.org/project/httpx/0.28.1/) |
| Streamlit / Plotly | **1.55.0** / **6.6.0** | Dashboard, обновляемые фрагменты и интерактивные временные ряды. [Streamlit](https://pypi.org/project/streamlit/1.55.0/), [st.fragment 1.55.0](https://docs.streamlit.io/1.55.0/develop/api-reference/execution-flow/st.fragment), [st.navigation 1.55.0](https://docs.streamlit.io/1.55.0/develop/api-reference/navigation/st.navigation), [Plotly](https://pypi.org/project/plotly/6.6.0/) |
| Pytest | **9.0.2** | Unit- и integration-тесты. [Релиз](https://pypi.org/project/pytest/9.0.2/) |
| GitHub Actions | `ubuntu-24.04`, `actions/checkout@v6.0.0`, `actions/setup-python@v6.0.0` | Workflow закрепляет Actions полными SHA и запускает Pytest и smoke. Проверки backend выделены на `ubuntu-24.04-arm`. Проверка на GitHub-hosted runner предстоит после публикации. [checkout](https://github.com/actions/checkout/releases/tag/v6.0.0), [setup-python](https://github.com/actions/setup-python/releases/tag/v6.0.0), [runner arm64](https://docs.github.com/en/actions/how-tos/write-workflows/choose-where-workflows-run/choose-the-runner-for-a-job), [CPython 3.11.18 для Ubuntu ARM](https://github.com/actions/python-versions/releases/tag/3.11.18-40260280589) |

## Платформы и сборка

Все сервисы по умолчанию используют архитектуру Docker. На Mac с Apple Silicon это `linux/arm64`. Нативному Flink требуется локальная сборка PyFlink из sdist, поскольку PyPI публикует CPython 3.11 Linux wheel только для x86_64. У опубликованного sdist уже есть сгенерированные исходники C. На arm64 фиксированный полный образ CPython служит компилятором, а PyFlink wheel собирается установщиком с выключенной изоляцией сборки и закреплёнными setuptools и wheel. Оба варианта копируют дистрибутив Flink и Temurin 11 из официального образа в Python slim Debian Bookworm. Так CPython 3.11.18 и системные библиотеки поступают из одного семейства образов. [Артефакты PyFlink](https://pypi.org/project/apache-flink/1.20.6/#files), [официальный Flink Docker](https://github.com/apache/flink-docker).

`linux/amd64` использует готовый manylinux wheel PyFlink. `apache-flink-libraries` и несколько старых зависимостей берутся из зафиксированных sdist на обеих платформах. JobManager, TaskManager и CLI используют тот же образ и интерпретатор. Базовые образы фиксируются digest индекса. Docker выбирает подходящий платформенный манифест из этого индекса.

| Индекс Docker | SHA-256 |
| --- | --- |
| `python:3.11.18-slim-bookworm` | `ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1` |
| `python:3.11.18-bookworm` | `44a0a52367a650db49c0a09d2ecf3abf3940061538a3ec6ae456ba251bd3b149` |
| `flink:1.20.6-scala_2.12-java11` | `ebdeccb7a5d9984d40f6d718787988141e4986527d90b4619c53750de2241977` |
| `apache/kafka:3.9.2` | `05b4616e0702ef2729327705d54ad6b50ea70b271c4b730fabd2320789fb7b02` |
| `postgres:16.16-bookworm` | `cd0e9518bda5f2ea667ff84d22795d089720c883f288e215d97ce57437e8ef37` |

| JAR / исходник | SHA-256 |
| --- | --- |
| `flink-sql-connector-kafka-3.4.0-1.20.jar` | `b860724fd97d7da0901bfc3859680442f4c1aa2b35ab944407558b393a1cf93e` |
| `flink-connector-jdbc-3.4.0-1.20.jar` | `de6e78774a55cd97aefd771db5ce4c30404b064897860960a5ad6e172b516699` |
| `postgresql-42.7.15.jar` | `9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881` |
| `apache_flink-1.20.6.tar.gz` | `7b6265d4e37d8b4c4db105a57c3bad74d697a79ba8275b73e41e83e6915b634d` |
| `apache_flink_libraries-1.20.6.tar.gz` | `7a234407daa291a4dbf2fc034343bbf16d648ba9c8f7f59a64b78e9205066c7b` |

Для обновления lock-файла исходный список редактируется в `requirements.in`. Затем выполните разрешение `uv pip compile --python-version 3.11.18 --python-platform <платформа> --generate-hashes --no-header --no-annotate <путь к .in> -o <временный lock>` для `aarch64-manylinux_2_36` и `x86_64-manylinux_2_36`. Для producer, backend, dashboard и тестов добавьте `--only-binary :all:`. Сверьте оба результата и повторите сборку и smoke.

JobManager и TaskManager используют по одному Kafka, JDBC и pgJDBC JAR в `/opt/flink/lib`. Загрузка классов и операции через коннекторы проверены на Linux ARM64. Dashboard использует Pydantic 2.12.5 для проверки REST-ответов. Сборка с хэшами и `pip check` прошли на Linux ARM64.
