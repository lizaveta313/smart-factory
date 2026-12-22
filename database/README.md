# База Smart Factory

- [Схема, эксплуатация и гарантии записи](../docs/POSTGRESQL.md).
- [Миграции](migrations/README.md), [SQL-диагностика](queries/diagnostics.sql), [примеры запросов](queries/api_preview.sql).
- `python -m database` поддерживает команды `init`, `check`, `cleanup` и `retention`. Контейнер уже включает закреплённые версии Psycopg и общего контракта каталога.

```bash
docker compose --profile persistence run --build --rm -T database-init
docker compose --profile persistence run --rm -T database-init check
docker compose --profile persistence run --rm -T database-init cleanup
```

Опция `cleanup --as-of 2026-12-09T12:00:00Z` предназначена для тестовой базы и задаёт часы для расчёта cutoff. Без неё используется `clock_timestamp()` PostgreSQL.

`database-init` настраивает отдельный reader при наличии `POSTGRES_READER_USER` и `POSTGRES_READER_PASSWORD`. Роль получает `CONNECT`, `USAGE` в `public` и `SELECT` на четыре прикладные таблицы и журнал миграций. Backend выполняет полный контракт через параметризованные запросы в `backend/repository.py`. Примеры `PREPARE` рассчитаны на одну сессию `psql`. [Настройки API и роли](../backend/README.md#reader-и-схема).
