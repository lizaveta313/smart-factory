"""Browser checks added to the Stage 8B live pipeline for Stage 8C."""

import json
from pathlib import Path
import re
from typing import TYPE_CHECKING

import httpx

from backend.models import Anomaly
from dashboard.analytics import DEVICE_TYPE_LABELS, SENSORS, device_name
from dashboard.anomalies import DIRECTIONS, journal_rows
from dashboard.ui import format_number
from producer.catalog import build_catalog
from scripts.kafka_check import Compose
from .flink_support import poll
from .recovery_support import Recovery

if TYPE_CHECKING:
    from playwright.sync_api import Browser, Page


def verify_stage8c(
    page: "Page", browser: "Browser", api: httpx.Client, probe: Recovery, job: str, directory: Path,
    *, catalog_size: int, anomalies_count: int, verify_expiry: bool = False,
) -> dict:
    from playwright.sync_api import expect

    def goto(name: str) -> None:
        page.get_by_role("link", name=name, exact=True).click()
        expect(page.get_by_role("heading", name=name, exact=True)).to_be_visible()

    def choose(label: str, option: str) -> None:
        combo = page.get_by_role("combobox", name=re.compile(re.escape(label) + r"$"))
        if combo.get_attribute("aria-expanded") != "true":
            combo.click()
        page.get_by_role("option", name=option, exact=True).click()
        expect(combo).to_have_attribute("aria-label", re.compile(re.escape(option)))

    def metric(label: str):
        return page.get_by_test_id("stMetric").filter(has=page.get_by_test_id("stMetricLabel").get_by_text(label, exact=True)).get_by_test_id("stMetricValue")

    def snapshot() -> dict:
        return api.get("/api/v1/streaming/metrics").raise_for_status().json()

    def refresh() -> None:
        page.get_by_role("button", name="Обновить сейчас", exact=True).click()

    def source(name: str):
        return page.locator(f".st-key-source-card-{name}-source")

    def screenshot(name: str) -> None:
        page.get_by_role("heading", level=1).scroll_into_view_if_needed()
        page.screenshot(path=directory / name, full_page=True)

    def rate_points() -> list[str]:
        return page.evaluate("""() => {
            const chart = [...document.querySelectorAll('.js-plotly-plot')]
                .find(plot => plot.layout?.yaxis?.title?.text === 'Событий/с');
            const trace = chart?.data[0];
            return trace ? trace.x.filter((_, i) => trace.y[i] != null) : [];
        }""")

    def check_journal(expected: list[Anomaly]) -> None:
        expect(metric("Аномалий")).to_have_text(str(len(expected)))
        rows = page.get_by_test_id("stTable").locator("tbody tr")
        expect(rows).to_have_count(len(expected))
        for index, record in enumerate(journal_rows(expected)):
            expect(rows.nth(index).locator("th, td")).to_have_text([str(value) for value in record.values()])

    stack = probe.stack
    page.set_viewport_size({"width": 1440, "height": 1700})
    goto("Аномалии")
    refresh()
    alerts = api.get("/api/v1/anomalies", params={"limit": 100}).raise_for_status().json()
    assert alerts["next_cursor"] is None and len(alerts["items"]) == anomalies_count > 1
    expected = [Anomaly.model_validate(row) for row in alerts["items"]]
    check_journal(expected)
    screenshot("anomalies.png")
    target = expected[0]
    device = next(item for item in build_catalog(catalog_size) if item.device_id == target.device_id)
    choose("Тип оборудования", DEVICE_TYPE_LABELS[device.device_type])
    choose("Устройство", f"{device_name(device)} · {device.device_id}")
    choose("Датчик", SENSORS[target.sensor][0])
    choose("Направление", DIRECTIONS[target.direction])
    matching = [row for row in expected if (row.device_id, row.sensor, row.direction) ==
                (target.device_id, target.sensor, target.direction)]
    check_journal(matching)
    screenshot("anomalies-filtered.png")

    goto("Метрики потока")
    final = poll(snapshot, lambda row: row["job_id"] == job and row["accepted_per_second"] == 0
                 and row["source_pending_records"] == 0 and row["latest_write_latency_samples"] > 0,
                 "drained streaming observations", timeout=45)
    refresh()
    expect(page.get_by_text(f"ID задания · {job}", exact=True)).to_be_visible()
    for label, field, unit in (
        ("Принято событий/с", "accepted_per_second", "events/s"), ("Непрочитано из Kafka", "source_pending_records", ""),
        ("Получено", "received_total", ""), ("Принято", "accepted_total", ""),
        ("Некорректных", "invalid_total", ""), ("Дубликатов", "duplicate_total", ""),
        ("Поздних", "too_late_total", ""), ("Всего слотов", "slots_total", ""),
        ("Свободных слотов", "slots_available", ""), ("Менеджеров задач", "task_managers", ""),
        ("Размер выборки задержки", "latest_write_latency_samples", ""),
        ("Задержка записи P95", "latest_write_latency_p95_ms", "ms"),
    ):
        expect(metric(label)).to_have_text(format_number(final[field], unit))
    screenshot("streaming-metrics.png")

    auto = page.get_by_role("checkbox", name="Автообновление")
    auto.locator("xpath=ancestor::label").click()
    expect(auto).to_be_checked()
    poll(rate_points, lambda points: len(points) >= 2, "two available rate observations", timeout=25)
    auto.locator("xpath=ancestor::label").click()
    expect(page.get_by_text("Автообновление приостановлено", exact=True)).to_be_visible()
    old_points = rate_points()
    assert len(set(old_points)) == len(old_points)
    goto("Аномалии")
    check_journal(matching)
    goto("Метрики потока")
    assert rate_points() == old_points
    refresh()
    poll(rate_points, lambda points: set(old_points) <= set(points) and len(points) == len(set(points)),
         "deduplicated rate history", timeout=12)

    saved = probe.cli("stop", job)["path"]
    poll(snapshot, lambda row: row["flink_status"] == "ok" and row["job_id"] is None, "no active Flink job", timeout=40)
    refresh()
    expect(metric("Принято событий/с")).to_have_text("—")
    expect(metric("Состояние задания Flink")).to_have_text("—")
    poll(lambda: probe.api.request("overview"), lambda row: row["slots-available"] >= 2,
         "free slots for restored job", timeout=35)
    restored_job = probe.start(snapshot=saved)
    assert restored_job != job
    baseline = poll(snapshot, lambda row: row["job_id"] == restored_job and row["job_status"] == "RUNNING",
                    "new Flink job baseline", timeout=45)
    assert baseline["accepted_per_second"] is None
    refresh()
    expect(page.get_by_text(f"ID задания · {restored_job}", exact=True)).to_be_visible()

    stack.run("stop", "jobmanager")
    try:
        degraded = poll(snapshot, lambda row: row["flink_status"] == "unavailable"
                        and row["database_status"] == "ok" and row["latest_write_latency_p50_ms"] is not None,
                        "Flink unavailable with PostgreSQL observations", timeout=32)
        refresh()
        expect(source("flink").get_by_text("Недоступно", exact=True)).to_be_visible()
        expect(source("postgresql").get_by_text("Доступно", exact=True)).to_be_visible()
        expect(metric("Задержка записи P50")).to_have_text(
            format_number(degraded["latest_write_latency_p50_ms"], "ms"),
        )
        expect(metric("Принято событий/с")).to_have_text("—")
        screenshot("source-unavailable.png" if verify_expiry else "streaming-unavailable.png")
    finally:
        stack.run("start", "jobmanager")
    poll(snapshot, lambda row: row["flink_status"] == "ok", "recovered Flink source", timeout=45)

    stack.run("stop", "postgres")
    try:
        poll(snapshot, lambda row: row["database_status"] == "unavailable" and row["flink_status"] == "ok",
             "PostgreSQL unavailable with Flink observations", timeout=35)
        refresh()
        expect(source("postgresql").get_by_text("Недоступно", exact=True)).to_be_visible()
        expect(source("flink").get_by_text("Доступно", exact=True)).to_be_visible()
        expect(metric("Задержка записи P50")).to_have_text("—")
    finally:
        stack.run("start", "postgres")
    poll(snapshot, lambda row: row["database_status"] == "ok", "recovered PostgreSQL source", timeout=45)
    refresh()
    expect(source("postgresql").get_by_text("Доступно", exact=True)).to_be_visible()
    stack.run("stop", "backend")
    try:
        refresh()
        expect(page.get_by_text("Нет связи с API.", exact=True).first).to_be_visible()
        expect(source("flink").get_by_text("Устарело", exact=True)).to_be_visible()
        expect(source("postgresql").get_by_text("Устарело", exact=True)).to_be_visible()
        expect(metric("Состояние задания Flink")).to_have_text("—")
        if verify_expiry:
            last_success = page.get_by_text(re.compile("^Последнее успешное обновление")).inner_text()
            page.wait_for_timeout(30_100)
            expect(page.get_by_text(last_success, exact=True)).to_be_visible()
            refresh()
            for name in ("flink", "postgresql"):
                expect(source(name).get_by_text("Недоступно", exact=True)).to_be_visible()
            expect(metric("Задержка записи P50")).to_have_text("—")
            screenshot("transport-cache-expired.png")
    finally:
        stack.run("--profile", "apps", "up", "-d", "--no-build", "--wait", "backend", timeout=75)
    api.base_url = httpx.URL("http://" + stack.run("port", "backend", "8000").stdout.strip())
    poll(snapshot, lambda row: row["flink_status"] == row["database_status"] == "ok", "API observations recovered",
         timeout=45)
    refresh()
    expect(source("flink").get_by_text("Доступно", exact=True)).to_be_visible()
    expect(source("postgresql").get_by_text("Доступно", exact=True)).to_be_visible()

    expect(page.get_by_test_id("stException")).to_have_count(0)
    result = {"alerts": len(expected), "filtered_alerts": len(matching), "rate_history_points": len(old_points),
              "job_before": job, "job_after": restored_job, "baseline": baseline["accepted_per_second"],
              "zero_rate": final["accepted_per_second"], "zero_pending": final["source_pending_records"],
              "flink_unavailable_db_p50_ms": degraded["latest_write_latency_p50_ms"],
              "transport_cache_expiry_checked": verify_expiry}
    (directory / "stage8c-browser.json").write_text(json.dumps(result, indent=2))

    # Exercise the real anomaly cursor with the same data and a smaller separate browser session.
    limited = Compose(stack.project, settings=stack.settings | {"DASHBOARD_MAX_ROWS": "2"})
    limited.run("--profile", "apps", "up", "-d", "--no-build", "--wait", "dashboard", timeout=65)
    frontend = "http://" + limited.run("port", "dashboard", "8501").stdout.strip()
    limited_page = browser.new_page(viewport={"width": 1440, "height": 1300})
    try:
        assert limited_page.goto(frontend + "/anomalies").ok
        expect(limited_page.get_by_text("2 записей аномалий", exact=False)).to_be_visible()
        expect(limited_page.get_by_text("Частичные результаты.", exact=False)).to_be_visible()
        limited_page.get_by_role("button", name="Следующая порция").click()
        expect(limited_page.get_by_text("История · фиксированный интервал", exact=False)).to_be_visible()
        expect(limited_page.get_by_text(str(journal_rows(expected[2:3])[0]["Время события (UTC)"]), exact=True)).to_be_visible()
        expect(limited_page.get_by_role("button", name="Первая порция")).to_be_enabled()
    finally:
        limited_page.close()
    return result | {"partial_cursor": "verified"}
