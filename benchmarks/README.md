# Smart Factory Benchmark

Инструменты запускают независимые Compose-проекты, собирают фактические показатели Kafka, Flink, PostgreSQL, REST и Docker, дренируют поток и сверяют результаты. [Методика, исторические результаты и ограничения](../docs/BENCHMARKS.md).

## Подготовка и запуск

Из корня репозитория подготовьте Python 3.11 с зависимостями из `tests/requirements.lock` (Linux ARM64/AMD64), Docker Engine и Compose. Для матрицы требуется Git-репозиторий с первым коммитом: версия исходников фиксируется в manifest.

```bash
python3.11 -m venv .venv
.venv/bin/python -m pip install --require-hashes --only-binary=:all: -r tests/requirements.lock
export PYTHON=.venv/bin/python
bash scripts/run_benchmark.sh --check --output benchmark-results/smoke
bash scripts/run_benchmark.sh --smoke --output benchmark-results/smoke
bash scripts/run_benchmark.sh --target-events-per-second 100 --parallelism 2 \
  --taskmanagers 1 --slots 4 --devices 60 --warmup 60 --measurement 180 \
  --seed 42 --anomaly-probability 0.01 --late-event-probability 0 \
  --repeat 1 --output benchmark-results/baseline
```

`--help` показывает параметры ресурсов, фаз, проб и retention. `--check` проверяет конфигурацию и расчёт хранения, `--check --check-environment` также проверяет доступность ресурсов Docker. Для опыта создаются уникальные локальные credentials, проект, тома и сеть. Результаты не следует добавлять в Git.

| Код | Результат |
| ---: | --- |
| 0 | Run завершён или конфигурация валидна |
| 1 | Ошибка запуска или выполнения |
| 2 | Отказ проверки конфигурации, RUN_ID или resume |
| 3 | Run неполон (например, drain timeout или сверка не пройдена) |
| 130 | SIGINT/SIGTERM |

`manifest.json` хранит принадлежность ресурсов и статус попытки, `summary.json` — достигнутую нагрузку, lifecycle, устойчивость и сверку. Для продолжения используется исходный RUN_ID и исходные параметры. Для незавершённой попытки runner создаёт новый RUN_ID с `retry_of`.

```bash
bash scripts/run_benchmark.sh --smoke --output benchmark-results/smoke --run-id "$RUN_ID" --resume
bash scripts/run_benchmark.sh --output benchmark-results/smoke --run-id "$RUN_ID" --cleanup
```

Обычный teardown сначала экспортирует диагностику, затем удаляет контейнеры, сети и тома текущего эксперимента. `--keep-resources` сохраняет их для диагностики; `--cleanup` проверяет принадлежность по manifest. При недоступном Docker повторите cleanup после восстановления. Локальные образы остаются в кэше.

## Матрица

```bash
bash scripts/run_benchmark_matrix.sh --dry-run
bash scripts/run_benchmark_matrix.sh --check
bash scripts/run_benchmark_matrix.sh --target-rate 100 --output benchmark-results/matrix
```

Матрица использует общий комплект локальных образов ARM64, который необходимо собрать перед первым live-run и сохранять до окончания серии.

```bash
docker build --platform linux/arm64 -f processor/Dockerfile -t sf-benchmark-flink:1.20.6 .
docker build --platform linux/arm64 -f producer/Dockerfile -t sf-benchmark-producer:3.11.18 .
docker build --platform linux/arm64 -f database/Dockerfile -t sf-benchmark-database:3.11.18 .
docker build --platform linux/arm64 -f backend/Dockerfile -t sf-benchmark-backend:3.11.18 .
```

`--target-rate` и `--parallelism` допускают повторение, `--repeats` задаёт число повторов. Для возобновления передайте те же фильтры, каталог и `--resume`. Измеряйте последовательно, при одинаковом бюджете CPU/RAM. Запуск профиля 10 000 требует отдельный подтверждённый допуск, описанный в [BENCHMARKS.md](../docs/BENCHMARKS.md#допуск-высокой-нагрузки).
