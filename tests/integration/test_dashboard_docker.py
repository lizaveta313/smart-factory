"""Stage 8B browser acceptance against an isolated live factory."""

from base64 import b64decode
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
import json
import os
from pathlib import Path
import re
from uuid import uuid4

import httpx
import pytest

from backend.models import Sensor
from dashboard.analytics import DEVICE_TYPE_LABELS, SENSORS
from dashboard.ui import format_number
from processor.models import epoch_ms
from producer.catalog import build_catalog, load_profiles
from scripts.kafka_check import Compose, coordinates
from .dashboard_stage8c_support import verify_stage8c
from .flink_support import BASE, TOPIC, ends, event, inject, poll, read
from .postgres_support import actual_analytics, compare_analytics, expected_analytics
from .recovery_support import Recovery

pytestmark = [
    pytest.mark.docker,
    pytest.mark.skipif(os.getenv("RUN_DASHBOARD_DOCKER_TESTS") != "1", reason="set RUN_DASHBOARD_DOCKER_TESTS=1"),
]
PROFILES = ("--profile", "apps", "--profile", "persistence", "--profile", "kafka")
ROUTE = "/api/v1/"


def test_dashboard_live_pipeline(tmp_path: Path) -> None:
    browser_module = pytest.importorskip("playwright.sync_api")
    expect = browser_module.expect
    stage8d = os.getenv("RUN_STAGE8D_DOCKER_TESTS") == "1"
    stage8c = stage8d or os.getenv("RUN_STAGE8C_DOCKER_TESTS") == "1"
    stage = "8d" if stage8d else "8c" if stage8c else "8b"
    project = os.getenv("DASHBOARD_TEST_PROJECT", f"smart-factory-stage{stage}-{uuid4().hex[:12]}")
    assert re.fullmatch(rf"smart-factory-stage{stage}-[a-z0-9]+", project)
    directory = Path(os.getenv("DASHBOARD_ARTIFACT_DIR", str(tmp_path))).resolve()
    directory.mkdir(parents=True, exist_ok=True)
    stage_settings = ({"BACKEND_LATENCY_WINDOW_SECONDS": "300", "BACKEND_METRICS_STALE_SECONDS": "7",
                       "BACKEND_METRICS_MAX_AGE_SECONDS": "15"} if stage8c else {})
    stack = Compose(project, settings={
        "COMPOSE_PROFILES": "", "DEVICE_COUNT": "26", "BACKEND_PORT": "0", "DASHBOARD_PORT": "0",
        "FLINK_UI_PORT": "0", "FLINK_KAFKA_GROUP_ID": f"stage6-test-{uuid4().hex}",
        "POSTGRES_HOST": "postgres", "API_BASE_URL": "http://backend:8000",
        "DASHBOARD_REFRESH_INTERVAL_SECONDS": "5", "DASHBOARD_MAX_ROWS": "30", **stage_settings,
    })
    try:
        stack.run(*PROFILES, "build", "jobmanager", "kafka-init", "database-init", "backend", "dashboard", timeout=900)
        stack.run(*PROFILES, "up", "-d", "--no-build", "--wait", "--wait-timeout", "130",
                  "kafka", "postgres", "jobmanager", "taskmanager", timeout=150)
        stack.run(*PROFILES, "run", "--rm", "--no-deps", "-T", "kafka-init", timeout=50)
        stack.run(*PROFILES, "run", "--rm", "--no-deps", "-T", "database-init", timeout=55)
        stack.run(*PROFILES, "up", "-d", "--no-build", "--wait", "--wait-timeout", "90",
                  "backend", "dashboard", timeout=110)
        frontend = "http://" + stack.run("port", "dashboard", "8501").stdout.strip()
        api_url = "http://" + stack.run("port", "backend", "8000").stdout.strip()
        assert httpx.get(frontend + "/_stcore/health", trust_env=False).text == "ok"
        before = ends(stack, TOPIC)
        assert before == {partition: 0 for partition in range(6)}, "Use a fresh isolated Kafka volume."
        probe = Recovery(stack, directory, stage="stage6")
        job = probe.start()
        print(f"Stage {stage.upper()} project {project}, Flink job {job}, dashboard {frontend}", flush=True)

        with httpx.Client(base_url=api_url, trust_env=False, timeout=7) as api, browser_module.sync_playwright() as pw:
            browser = pw.chromium.launch()
            page = browser.new_page(viewport={"width": 1440, "height": 1100}, timezone_id="America/New_York")
            page.set_default_timeout(12000)
            errors: list[str] = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            assert page.goto(frontend).ok

            def metric(label: str):
                return page.get_by_test_id("stMetric").filter(has=page.get_by_test_id("stMetricLabel").get_by_text(label, exact=True)).get_by_test_id("stMetricValue")

            def choose(label: str, option: str) -> None:
                combo = page.get_by_role("combobox", name=re.compile(re.escape(label) + r"$"))
                entry = page.get_by_role("option", name=option, exact=True)
                for _ in range(4):
                    if combo.get_attribute("aria-expanded") != "true":
                        combo.click()
                    try:
                        entry.click(timeout=2200)
                    except browser_module.TimeoutError:
                        if combo.get_attribute("aria-expanded") == "true":
                            combo.press("Escape")
                        continue
                    expect(combo).to_have_attribute("aria-label", re.compile(re.escape(option)))
                    return
                page.screenshot(path=directory / "selection-failure.png")
                raise AssertionError(f"Could not select {option!r} in {label!r}: {combo.get_attribute('aria-label')}")

            def goto(name: str) -> None:
                page.get_by_role("link", name=name, exact=True).click()
                expect(page.get_by_role("heading", name=name, exact=True)).to_be_visible()

            def refresh() -> None:
                page.get_by_role("button", name="Обновить сейчас", exact=True).click()

            def api_data(route: str, **params):
                result = api.get(ROUTE + route, params=params)
                result.raise_for_status()
                return result.json()

            def api_windows(**params):
                page_data = api_data("aggregates", **params, limit=500)
                assert page_data["next_cursor"] is None
                return page_data["items"]

            expect(metric("Устройств в каталоге")).to_have_text("26")
            expect(metric("Событий в закрытых окнах")).to_have_text("0")
            expect(page.get_by_text("Нет завершённых окон", exact=True)).to_be_visible()
            page.screenshot(path=directory / "overview-empty.png", full_page=True)
            goto("Оборудование")
            expect(page.get_by_text("Телеметрии пока нет", exact=True)).to_be_visible()
            expect(page.get_by_role("button", name="Следующая страница")).to_be_enabled()
            page.get_by_role("button", name="Следующая страница").click()
            expect(page.get_by_text("1 строк каталога", exact=False)).to_be_visible()
            expect(page.get_by_role("combobox", name=re.compile("Устройство$"))).to_have_attribute(
                "aria-label", re.compile("compressor-001"),
            )
            page.screenshot(path=directory / "equipment-no-telemetry.png", full_page=True)
            if stage8c:
                goto("Аномалии")
                expect(page.get_by_text("По выбранным фильтрам аномалий нет.", exact=True)).to_be_visible()
                page.screenshot(path=directory / "anomalies-empty.png", full_page=True)
            goto("Обзор")
            generation = {
                "DEVICE_COUNT": "20", "EVENTS_PER_SECOND": "100", "RANDOM_SEED": "42", "RUN_ID": str(uuid4()),
                "ANOMALY_PROBABILITY": "0.01", "LATE_EVENT_PROBABILITY": "0.02", "START_TIME_UTC": "",
            }
            options = [argument for key, value in generation.items() for argument in ("-e", f"{key}={value}")]
            with ThreadPoolExecutor(max_workers=1) as pool:
                produced = pool.submit(stack.run, *PROFILES, "run", "--rm", "--no-deps", "-T", *options,
                                       "kafka-producer", "--sink", "kafka", "--count", "1000", timeout=75)
                expect(metric("Активных устройств")).to_have_text(re.compile(r"^[1-9][0-9]*$"), timeout=35000)
                output = produced.result()
            stats, = [json.loads(line) for line in output.stderr.splitlines() if '"kind":"finished"' in line]
            after = ends(stack, TOPIC)
            records = read(stack, TOPIC, before, after)
            assert len(records) == stats["acknowledged_total"] == stats["generated_total"] == 1000
            payloads = {coordinates(record): json.loads(b64decode(record["value_base64"])) for record in records}
            outcomes = probe.outcomes(records)
            counts = Counter(outcome["outcome"] for outcome in outcomes)
            (directory / "cohort.json").write_text(json.dumps({"project": project, "producer": stats,
                "main_outcomes": counts, "offsets_start": before, "offsets_end": after}, indent=2))
            accepted = [payloads[coordinates(outcome)] for outcome in outcomes if outcome["outcome"] == "accepted"]
            oracle = expected_analytics(accepted)
            population = {device.device_id for device in build_catalog(20)}
            last_end = max(datetime.fromisoformat(row["window_end"]) for row in oracle["window_aggregates"])
            print(f"Main cohort {dict(counts)}, waiting for final window {last_end}", flush=True)
            when = poll(lambda: datetime.now(UTC), lambda now: now >= last_end + timedelta(seconds=5),
                        "tail wall clock", timeout=85)
            prior, _ = probe.traces()
            tail = inject(stack, [(partition, *event(20 + partition, epoch_ms(when) - epoch_ms(BASE)))
                                  for partition in range(6)])
            assert {row["outcome"] for row in probe.outcomes(tail, prior)} == {"accepted"}
            watermark = probe.watermark(job, epoch_ms(last_end) - 1)
            actual = poll(lambda: actual_analytics(stack, population), lambda value: all(
                len(value[table]) == len(expected) for table, expected in oracle.items()), "canonical SQL rows", timeout=45)
            reconciled = compare_analytics(actual, oracle)
            summary = api_data("overview")
            (directory / "reconciliation.json").write_text(json.dumps({"tail": tail, "watermarks": watermark,
                "sql": reconciled, "overview": summary}, indent=2))
            assert summary["known_devices"] == 26 and summary["finalized_events"] == counts["accepted"]
            assert summary["anomaly_count"] == len(actual["anomalies"])
            refresh()
            expect(metric("Событий в закрытых окнах")).to_have_text(f"{summary['finalized_events']:,}")
            expect(metric("Аномалий")).to_have_text(f"{summary['anomaly_count']:,}")
            expect(metric("Состояние потока")).to_have_text("Работает")
            def formatted(value: int) -> str:
                return f"{value:,}"
            for field, label in (("known_devices", "Устройств в каталоге"), ("active_devices", "Активных устройств")):
                expect(metric(label)).to_have_text(formatted(summary[field]))

            plots = page.locator(".js-plotly-plot")
            expect(plots).to_have_count(2)
            pie_chart = page.wait_for_function(
                """() => [...document.querySelectorAll('.js-plotly-plot')]
                    .find(el => el.data?.[0]?.type === 'pie')""",
            )
            pie = pie_chart.evaluate("(el) => ({labels:el.data[0].labels, values:el.data[0].values})")
            assert pie["labels"] == ["Норма", "Предупреждение", "Неактивно", "Нет данных"] and sum(pie["values"]) == 26
            windows = api_windows(window_kind="tumbling_10s")
            sums: Counter[str] = Counter()
            for row in windows[:30]:
                sums[row["window_end"]] += row["event_count"]
            page.wait_for_function(
                """expected => {
                    const chart = [...document.querySelectorAll('.js-plotly-plot')]
                        .find(plot => plot.layout?.xaxis?.title?.text === 'Конец окна (UTC)');
                    const trace = chart?.data?.[0];
                    return trace?.x?.length === expected.length && trace?.y?.length === expected.length
                        && expected.every(([stamp, count], i) => trace.x[i] === stamp && trace.y[i] === count);
                }""",
                arg=list(sorted(sums.items())),
                timeout=15000,
            )
            if len(windows) > 30:
                expect(page.get_by_text("Частичная история.", exact=False)).to_be_visible()
                page.get_by_role("button", name="Следующая порция").click()
                expect(page.get_by_text("История · фиксированный интервал", exact=False)).to_be_visible()
                expect(page.get_by_text("Частичная история.", exact=False)).to_be_visible()
                page.get_by_role("button", name="К текущим данным").click()
            page.set_viewport_size({"width": 1440, "height": 1700})
            expect(page.get_by_text("История онлайн", exact=False)).to_be_visible()
            page.screenshot(path=directory / "overview.png", full_page=True)
            page.set_viewport_size({"width": 1440, "height": 1100})

            choose("Тип оборудования", "Электродвигатель")
            motors = api_data("overview", device_type="electric_motor")
            expect(metric("Устройств в каталоге")).to_have_text(formatted(motors["known_devices"]))
            expect(metric("Событий в закрытых окнах")).to_have_text(formatted(motors["finalized_events"]))
            auto = page.get_by_role("checkbox", name="Автообновление")
            auto.locator("xpath=ancestor::label").click()
            expect(page.get_by_text("Автообновление приостановлено", exact=True)).to_be_visible()
            goto("Оборудование")
            page.get_by_role("button", name="К текущим данным").click()
            verified_types = []
            for profile in load_profiles():
                choose("Тип оборудования", DEVICE_TYPE_LABELS[profile.device_type])
                choose("Устройство", f"{DEVICE_TYPE_LABELS[profile.device_type]} 001 · {profile.id_prefix}-001")
                device = api_data(f"equipment/{profile.id_prefix}-001")
                assert device["latest"] is not None
                table = page.get_by_test_id("stTable")
                for reference in profile.sensors:
                    name, unit = SENSORS[Sensor(reference.name)]
                    row = table.get_by_role("row").filter(has_text=name)
                    value = device["latest"]["readings"][reference.name]
                    expect(row.get_by_text(format_number(value, unit, decimals=3), exact=True)).to_be_visible()
                assert table.locator("tbody tr").count() == len(profile.sensors)
                verified_types.append(profile.device_type)

            cooling = "cooling-001"
            choose("Датчик", "Влажность")
            choose("Окно", "Скользящие окна · 60 с, шаг 10 с")
            choose("Период", "Последний час")
            expect(plots).to_have_count(1)
            page.wait_for_function("""() => {
                const chart = document.querySelector('.js-plotly-plot');
                const revision = chart?.layout?.uirevision ?? '';
                return revision.includes('humidity_pct') && revision.includes('sliding_60s_10s')
                    && revision.includes('Last hour');
            }""", timeout=15000)
            series = plots.evaluate("(el) => el.data.map(trace=>({name:trace.name,x:trace.x,y:trace.y}))")
            expected = api_windows(device_id=cooling, sensor="humidity_pct", window_kind="sliding_60s_10s")
            assert expected
            for trace, field in zip(series, ("avg", "min", "max"), strict=True):
                assert dict((x, y) for x, y in zip(trace["x"], trace["y"], strict=True) if y is not None) == {
                    row["window_end"]: row["stats"]["humidity_pct"][field] for row in expected
                }
            page.set_viewport_size({"width": 1440, "height": 1700})
            page.screenshot(path=directory / "equipment.png", full_page=True)
            plots.scroll_into_view_if_needed()
            page.screenshot(path=directory / "equipment-history.png", full_page=True)
            page.set_viewport_size({"width": 1440, "height": 1100})
            select_device = page.get_by_role("combobox", name=re.compile("Устройство$"))
            goto("Обзор")
            expect(metric("Устройств в каталоге")).to_have_text(formatted(motors["known_devices"]))
            goto("Оборудование")
            expect(select_device).to_have_attribute("aria-label", re.compile(cooling))
            expect(page.get_by_role("combobox", name=re.compile("Окно$"))).to_have_attribute(
                "aria-label", re.compile("Скользящие"),
            )
            choose("Состояние", "Нет данных")
            expect(page.get_by_text("Предыдущее устройство не соответствует фильтрам", exact=False)).to_be_visible()
            expect(select_device).to_have_attribute("aria-label", "Устройство")

            last = page.get_by_text(re.compile("^Последнее успешное обновление"))
            previous = last.inner_text()
            page.wait_for_timeout(5500)
            expect(last).to_have_text(previous)
            refresh()
            expect(last).not_to_have_text(previous)

            stage_checks = {}
            if stage8c:
                stage_checks = verify_stage8c(page, browser, api, probe, job, directory, catalog_size=26,
                                             anomalies_count=len(actual["anomalies"]), verify_expiry=stage8d)
            else:
                goto("Обзор")
                stack.run("stop", "jobmanager")
                try:
                    poll(lambda: api_data("streaming/metrics"), lambda snap: snap["flink_status"] != "ok", "Flink outage")
                    refresh()
                    expect(metric("Состояние потока")).to_have_text("Неизвестно")
                    expect(metric("Событий в закрытых окнах")).to_have_text(formatted(motors["finalized_events"]))
                    expect(plots).to_have_count(2)
                    page.screenshot(path=directory / "overview-flink-stale.png", full_page=True)
                finally:
                    stack.run("start", "jobmanager")
                stack.run("stop", "backend")
                try:
                    refresh()
                    expect(page.get_by_text("Нет связи с API.", exact=True).first).to_be_visible()
                    expect(page.get_by_text("Устарело · загружено", exact=False).first).to_be_visible()
                    page.screenshot(path=directory / "overview-api-error.png", full_page=True)
                finally:
                    stack.run("start", "backend")
            assert not errors, errors
            if not stage8c:
                expect(page.get_by_test_id("stException")).to_have_count(0)
            result = {"project": project, "job": job, "producer": stats, "main_outcomes": counts,
                      "main_population": sorted(population), "tail": tail, "watermarks": watermark,
                      "sql": reconciled, "windows": dict(Counter(row["window_kind"] for row in actual["window_aggregates"])),
                      "overview": summary, "filtered_overview": motors, "verified_types": verified_types,
                      "browser": browser.version, "stage_checks": stage_checks}
            (directory / f"stage{stage}-results.json").write_text(json.dumps(result, indent=2))
            print(json.dumps(result), flush=True)
            browser.close()
    finally:
        logs = stack.run(*PROFILES, "logs", "--no-color", "--tail=350", timeout=35, check=False)
        (directory / "compose.log").write_text(logs.stdout + logs.stderr)
        stack.run(*PROFILES, "stop", timeout=90, check=False)
