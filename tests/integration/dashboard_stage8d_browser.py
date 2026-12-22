"""Chromium viewport, interaction and presentation checks against the live Stage 8D stack."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
import re
import sys
import time

import httpx
from playwright.sync_api import Browser, Page, expect, sync_playwright

from backend.models import Equipment
from dashboard.analytics import device_name
from scripts.kafka_check import Compose
from tests.integration.flink_support import poll

PAGES = {
    "Обзор": ("/", "overview"),
    "Оборудование": ("/equipment", "equipment-monitoring"),
    "Аномалии": ("/anomalies", "anomaly-alerts"),
    "Метрики потока": ("/streaming", "streaming-metrics"),
}
VIEWPORTS = ((1920, 1080), (1440, 900), (768, 1024), (390, 844))


def metric(page: Page, label: str):
    return page.get_by_test_id("stMetric").filter(has=page.get_by_test_id("stMetricLabel").get_by_text(label, exact=True)).get_by_test_id("stMetricValue")


def choose(page: Page, label: str, choice: str) -> None:
    combo = page.get_by_role("combobox", name=re.compile(re.escape(label) + r"$"))
    if combo.get_attribute("aria-expanded") != "true":
        combo.click()
    combo.fill(choice)
    page.get_by_role("option", name=choice, exact=True).click()
    expect(combo).to_have_attribute("aria-label", re.compile(re.escape(choice)))


def sidebar(page: Page, opened: bool) -> None:
    panel = page.get_by_test_id("stSidebar")
    if panel.get_attribute("aria-expanded") != str(opened).lower():
        name = "keyboard_double_arrow_right" if opened else "keyboard_double_arrow_left"
        page.get_by_role("button", name=name, exact=True).click()
        expect(panel).to_have_attribute("aria-expanded", str(opened).lower())
    if not opened:
        page.wait_for_function(
            """() => document.querySelector('[data-testid=stSidebar]').getBoundingClientRect().right <= 1""",
        )


def navigate(page: Page, title: str) -> None:
    sidebar(page, True)
    page.get_by_role("link", name=title, exact=True).click()
    expect(page.get_by_role("heading", name=title, level=1)).to_be_visible()
    if page.viewport_size and page.viewport_size["width"] < 1000:
        sidebar(page, False)


def history_revision(page: Page, *parts: str) -> None:
    page.wait_for_function(
        """parts => [...document.querySelectorAll('.js-plotly-plot')].some(chart =>
            chart.data?.length && parts.every(part => String(chart.layout?.uirevision).includes(part)))""",
        arg=parts,
    )


def layout(page: Page) -> dict:
    measures = page.evaluate("""() => {
        const main = document.querySelector('[data-testid=stMain]');
        const clipped = [...main.querySelectorAll('[data-testid=stMetricValue] p, [data-testid=stMetricLabel] p')]
            .filter(el => el.scrollWidth > el.clientWidth + 2).map(el => el.textContent);
        const charts = [...main.querySelectorAll('.js-plotly-plot')].map(el => {
            const rect = el.getBoundingClientRect();
            const axis = el.layout?.xaxis?.title?.text ?? 'categories';
            return {left: Math.round(rect.left), right: Math.round(rect.right), width: Math.round(rect.width), axis};
        });
        return {viewport: [innerWidth, innerHeight], document: document.documentElement.scrollWidth,
                main_width: main.clientWidth, main_scroll: main.scrollWidth, clipped, charts};
    }""")
    width = measures["viewport"][0]
    assert measures["document"] <= width + 1 and measures["main_scroll"] <= measures["main_width"] + 1, measures
    assert not measures["clipped"], measures
    assert all(220 <= chart["width"] and chart["left"] >= -1 and chart["right"] <= width + 1
               for chart in measures["charts"]), measures
    return measures


def matrix(browser: Browser, url: str, directory: Path) -> list[dict]:
    records = []
    output = directory / "matrix"
    output.mkdir(exist_ok=True)
    for width, height in VIEWPORTS:
        page = browser.new_page(viewport={"width": width, "height": height}, timezone_id="America/New_York")
        errors: list[str] = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.goto(url)
        for title, (_, slug) in PAGES.items():
            navigate(page, title)
            plots = page.locator(".js-plotly-plot")
            expect(plots).to_have_count({"Обзор": 2, "Оборудование": 1,
                                             "Аномалии": 2, "Метрики потока": 3}[title], timeout=24000)
            expect(page.get_by_role("button", name="Обновить сейчас")).to_be_enabled()
            expect(page.get_by_test_id("stException")).to_have_count(0)
            measures = layout(page)
            records.append({"page": title} | measures)
            page.get_by_role("heading", name=title, level=1).scroll_into_view_if_needed()
            page.screenshot(path=output / f"{slug}-{width}x{height}.png")
        navigate(page, "Оборудование")
        selected = page.get_by_role("combobox", name=re.compile("Устройство$"))
        choose(page, "Устройство", "Электродвигатель 001 · motor-001")
        history_revision(page, "motor-001")
        choose(page, "Датчик", "Вибрация")
        history_revision(page, "vibration_mm_s")
        choose(page, "Окно", "Скользящие окна · 60 с, шаг 10 с")
        history_revision(page, "vibration_mm_s", "sliding_60s_10s")
        choose(page, "Период", "Последний час")
        history_revision(page, "vibration_mm_s", "sliding_60s_10s", "Last hour")
        expect(page.get_by_text("История · фиксированный интервал", exact=False)).to_be_visible()
        navigate(page, "Обзор")
        navigate(page, "Оборудование")
        history_revision(page, "motor-001", "vibration_mm_s", "sliding_60s_10s", "Last hour")
        expect(selected).to_have_attribute("aria-label", re.compile("motor-001"))
        expect(page.get_by_role("combobox", name=re.compile("Датчик$"))).to_have_attribute("aria-label", re.compile("Вибрация"))
        expect(page.get_by_role("combobox", name=re.compile("Окно$"))).to_have_attribute("aria-label", re.compile("Скользящие"))
        expect(page.get_by_role("combobox", name=re.compile("Период$"))).to_have_attribute("aria-label", re.compile("Последний час"))
        assert not errors, errors
        page.close()
        (directory / "viewport-results.json").write_text(json.dumps(records, indent=2))
        print(f"Chromium matrix {width}×{height}: four pages, filters and device retained", flush=True)
    return records


def zoom_checks(page: Page, url: str) -> dict:
    page.goto(url + "/equipment")
    plot = page.locator(".js-plotly-plot")
    expect(plot).to_have_count(1)
    choose(page, "Период", "Произвольный интервал UTC")
    end = datetime.now(UTC) - timedelta(seconds=35)
    for label, stamp in (("Начало (UTC)", end - timedelta(minutes=10)), ("Конец (UTC)", end)):
        field = page.get_by_role("textbox", name=label)
        field.fill(stamp.isoformat(timespec="seconds").replace("+00:00", "Z"))
        field.press("Enter")
    page.wait_for_function("""until => [...document.querySelectorAll('.js-plotly-plot')].some(el =>
        el.layout?.uirevision?.includes('Custom UTC interval') && el.data[0].x.length > 3
        && Date.parse(el.data[0].x.at(-1)) < Date.parse(until))""", arg=end.isoformat(timespec="seconds"))

    def snapshot() -> dict:
        return plot.evaluate("""el => ({range: el._fullLayout.xaxis.range, auto: el._fullLayout.xaxis.autorange,
               points: el.data[0].x, revision: el.layout.uirevision})""")

    def drag(pan: bool = False) -> dict:
        area = plot.locator(".nsewdrag")
        area.scroll_into_view_if_needed()
        box = area.bounding_box()
        assert box
        prior = snapshot()["range"]
        x, y, w, h = (box[k] for k in ("x", "y", "width", "height"))
        page.mouse.move(x + w * .23, y + h * .26)
        page.mouse.down()
        page.mouse.move(x + w * (.37 if pan else .74), y + h * (.26 if pan else .73), steps=14)
        page.mouse.up()
        return poll(snapshot, lambda current: current["range"] != prior, "changed Plotly range", timeout=8)

    initial = drag()
    plot.locator('[data-title="Перемещение"]').click(force=True)
    panned = drag(pan=True)
    assert panned["range"] != initial["range"]
    label = page.get_by_text(re.compile("^Последнее успешное обновление"))
    previous = label.inner_text()
    expect(label).not_to_have_text(previous, timeout=10000)
    assert snapshot()["range"] == panned["range"]
    previous = label.inner_text()
    page.wait_for_timeout(1100)
    page.get_by_role("button", name="Обновить сейчас").click()
    expect(label).not_to_have_text(previous, timeout=3500)
    manual = snapshot()
    assert manual["points"] == panned["points"] and manual["range"] == panned["range"]

    choose(page, "Период", "Последние 15 минут")
    poll(snapshot, lambda data: data["revision"] != manual["revision"], "live Plotly revision", timeout=12)
    plot.locator('[data-title="Масштабирование"]').click(force=True)
    drag()
    plot.locator('[data-title="Перемещение"]').click(force=True)
    live_zoom = drag(pan=True)
    updated = poll(snapshot, lambda data: len(data["points"]) > len(live_zoom["points"]), "new finalized window", timeout=55)
    assert updated["revision"] == live_zoom["revision"]

    changes = []
    for field, value in (("Устройство", "Электродвигатель 001 · motor-001"), ("Датчик", "Вибрация"),
                         ("Окно", "Скользящие окна · 60 с, шаг 10 с"), ("Период", "Последний час")):
        before = snapshot()["revision"]
        choose(page, field, value)
        current = poll(snapshot, lambda data: data["revision"] != before, f"{field} Plotly revision", timeout=14)
        changes.append({"control": field, "autorange": current["auto"]})
    return {"unchanged_automatic": True, "unchanged_manual": True, "pan_changed_range": True,
            "new_points": len(updated["points"]) - len(live_zoom["points"]),
            "new_point_retained_zoom": updated["range"] == live_zoom["range"], "filter_changes": changes}


def presentation(browser: Browser, url: str, api: httpx.Client, directory: Path) -> dict:
    page = browser.new_page(viewport={"width": 1920, "height": 1080}, timezone_id="America/New_York")
    page.goto(url)
    expect(metric(page, "Устройств в каталоге")).to_have_text("20")
    expect(metric(page, "Активных устройств")).to_have_text("20")
    expect(page.locator(".js-plotly-plot")).to_have_count(2)
    page.screenshot(path=directory / "overview.png")
    page.set_viewport_size({"width": 1440, "height": 900})
    page.screenshot(path=directory / "responsive-laptop.png")

    navigate(page, "Оборудование")
    expect(page.get_by_text("Состояние: Норма", exact=False)).to_be_visible(timeout=12000)
    page.get_by_role("heading", name="История датчика").scroll_into_view_if_needed()
    page.screenshot(path=directory / "equipment-monitoring.png")
    toggle = page.get_by_role("checkbox", name="Автообновление")
    toggle.locator("xpath=ancestor::label").click()
    expect(toggle).not_to_be_checked()
    deadline = time.monotonic() + 50
    warning = ""
    while time.monotonic() < deadline:
        items = api.get("/api/v1/equipment", params={"status": "warning"}).raise_for_status().json()["items"]
        if not items:
            time.sleep(.45)
            continue
        item = items[0]
        display = f"{device_name(Equipment.model_validate(item))} · {item['device_id']}"
        if item["device_id"] not in (page.get_by_role("combobox", name=re.compile("Устройство$"))
                                     .get_attribute("aria-label") or ""):
            choose(page, "Устройство", display)
        warning_caption = page.get_by_text("Состояние: Предупреждение", exact=False)
        if not warning_caption.is_visible():
            page.get_by_role("button", name="Обновить сейчас").click()
            try:
                expect(warning_caption).to_be_visible(timeout=650)
            except AssertionError:
                continue
        warning = item["device_id"]
        break
    assert warning, "No live warning observed"
    page.get_by_text("Состояние: Предупреждение", exact=False).scroll_into_view_if_needed()
    page.screenshot(path=directory / "equipment-warning.png")
    toggle.locator("xpath=ancestor::label").click()

    page.set_viewport_size({"width": 1920, "height": 1080})
    navigate(page, "Аномалии")
    expect(page.get_by_role("heading", name="Журнал аномалий")).to_be_visible()
    page.get_by_role("heading", level=1).scroll_into_view_if_needed()
    page.screenshot(path=directory / "anomaly-alerts.png")
    navigate(page, "Метрики потока")
    expect(metric(page, "Принято событий/с")).to_have_text(re.compile(r"^[1-9][0-9.]* событ/с$"), timeout=18000)
    expect(page.locator(".js-plotly-plot")).to_have_count(3, timeout=24000)
    page.get_by_role("heading", level=1).scroll_into_view_if_needed()
    page.screenshot(path=directory / "streaming-metrics.png")
    available = api.get("/api/v1/streaming/metrics").raise_for_status().json()
    assert available["latest_write_latency_window_s"] == 60 and available["parallelism"] == 2
    assert available["task_managers"] == 1 and available["slots_total"] == 2 and available["job_status"] == "RUNNING"
    page.close()
    return {"warning_device": warning, "streaming": available}


def keyboard_pause(browser: Browser, url: str, stack: Compose) -> dict:
    page = browser.new_page(viewport={"width": 1440, "height": 900})
    page.goto(url)
    filter_ = page.get_by_role("combobox", name=re.compile("Тип оборудования$"))
    filter_.focus()
    filter_.press("ArrowDown")
    expect(page.get_by_role("option", name="Электродвигатель", exact=True)).to_be_visible()
    filter_.press("Escape")
    toggle = page.get_by_role("checkbox", name="Автообновление")
    toggle.focus()
    toggle.press("Space")
    expect(toggle).not_to_be_checked()
    stamp = page.get_by_text(re.compile("^Последнее успешное обновление"))
    before = stamp.inner_text()

    def requests() -> int:
        return stack.run("--profile", "apps", "logs", "--no-color", "backend", timeout=30).stdout.count(
            '"/api/v1/streaming/metrics"'
        )

    initial = requests()
    page.wait_for_timeout(5600)
    assert requests() == initial
    expect(stamp).to_have_text(before)
    refresh = page.get_by_role("button", name="Обновить сейчас")
    refresh.focus()
    assert refresh.evaluate("el => el.matches(':focus-visible')")
    refresh.press("Enter")
    expect(stamp).not_to_have_text(before)
    assert requests() == initial + 1
    page.close()
    return {"background_requests_on_pause": 0, "streaming_requests_per_manual_cycle": 1, "keyboard_focus_visible": True}


def main(directory: Path, phases: set[str]) -> None:
    urls = json.loads((directory / "live.json").read_text())
    url = urls["dashboard"]
    stack = Compose("smart-factory-stage8d-live", settings=json.loads((directory / "compose-settings.json").read_text()))
    output = directory / "live-browser.json"
    result = json.loads(output.read_text()) if output.exists() else {}
    with sync_playwright() as pw, httpx.Client(base_url=urls["backend"], trust_env=False, timeout=7) as api:
        browser = pw.chromium.launch()
        result["browser"] = browser.version
        if "presentation" in phases:
            result["presentation"] = presentation(browser, url, api, directory)
            output.write_text(json.dumps(result, indent=2))
        if "zoom" in phases:
            page = browser.new_page(viewport={"width": 1440, "height": 900}, timezone_id="America/New_York")
            result["zoom"] = zoom_checks(page, url)
            page.close()
            (directory / "zoom-results.json").write_text(json.dumps(result["zoom"], indent=2))
            output.write_text(json.dumps(result, indent=2))
        if "matrix" in phases:
            result["viewport_cases"] = len(matrix(browser, url, directory))
            mobile = directory / "matrix" / "overview-390x844.png"
            (directory / "responsive-mobile.png").write_bytes(mobile.read_bytes())
            output.write_text(json.dumps(result, indent=2))
        if "keyboard" in phases:
            result["keyboard"] = keyboard_pause(browser, url, stack)
            page = browser.new_page(viewport={"width": 960, "height": 540}, device_scale_factor=2)
            page.goto(url)
            expect(metric(page, "Устройств в каталоге")).to_have_text("20")
            result["zoomed_viewport_reflow"] = layout(page)["viewport"]
            page.close()
        output.write_text(json.dumps(result, indent=2))
        print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main(Path(sys.argv[1]), set(sys.argv[2:]) or {"presentation", "zoom", "matrix", "keyboard"})
