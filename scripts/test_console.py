"""Check the static replay locally with Chromium.

    python -m pip install playwright
    python -m playwright install chromium
    python scripts/test_console.py

Set CHROME_PATH to use a local Chromium executable instead of the bundled one.
"""

import json
import os
import threading
from contextlib import contextmanager
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from playwright.sync_api import Page, expect, sync_playwright

WEB = Path(__file__).resolve().parents[1] / "web"
VIEWS = ("rate", "pending", "p95_ms")


class StaticHandler(SimpleHTTPRequestHandler):
    def log_request(self, code="-", size="-"):
        pass  # Only report errors from the local server.


@contextmanager
def serve():
    handler = partial(StaticHandler, directory=WEB)
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/"
        finally:
            server.shutdown()
            thread.join()


# Batch input events in the page to avoid thousands of browser round trips.
# Read only the public DOM, without access to any internal application state.
SWEEP = """
count => {
    const range = document.querySelector("#time");
    const texts = selector => Array.from(document.querySelectorAll(selector), e => e.textContent);
    return Array.from({length: count}, (_, tick) => {
        range.value = tick;
        range.dispatchEvent(new Event("input"));
        const svg = document.querySelector("#chart");
        if (!svg.querySelector("path") || /NaN|Infinity/.test(svg.innerHTML))
            throw Error("Invalid chart at second " + tick);
        return {
            cards: texts("#kpis strong"),
            ledger: texts("#accounting b"),
            details: texts("#details b"),
            legend: texts("#legend b")
        };
    });
}
"""


def sweep(page: Page, scenario: dict) -> None:
    name, frames = scenario["id"], scenario["frames"]
    page.locator(f'[data-scenario="{name}"]').click()
    for view in VIEWS:
        button = page.locator(f'[data-view="{view}"]')
        button.click()
        expect(button).to_have_attribute("aria-pressed", "true")
        rows = page.evaluate(SWEEP, len(frames))
        for tick, (frame, actual) in enumerate(zip(frames, rows, strict=True)):
            ms = frame["p95_ms"]
            lag = f"{ms / 1000:.1f} s" if ms >= 1000 else f"{ms} ms"
            if not frame["out_rate"]:
                lag = "—"
            rate = frame["out_rate"]
            if name == "schema":  # Quarantined events have receipts but aren't stored.
                rate = frame["accepted"] - (frames[tick - 1]["accepted"] if tick else 0)
            legends = {
                "rate": [f'{frame["in_rate"]:,}/s', f"{rate:,}/s"],
                "pending": [f'{frame["pending"]:,}'],
                "p95_ms": [lag],
            }
            expected = {
                "cards": [f"{frame[k]:,}" for k in ("sent", "accepted", "pending")] + [lag],
                "ledger": [f"{frame[k]:,}" for k in ("accepted", "quarantined", "pending")],
                "details": [f"{frame[k]:,}" for k in ("duplicates", "late", "alerts")],
                "legend": legends[view],
            }
            assert actual == expected, (name, view, tick, expected, actual)
        expect(page.locator("#status")).to_have_text("All IDs accounted for")
    print(f"{name} passed {len(frames)} frames × {len(VIEWS)} chart views")


def controls(page: Page, url: str, traces: dict) -> None:
    find = page.locator
    for width in (1440, 768, 390, 320):
        page.set_viewport_size({"width": width, "height": 900})
        assert page.evaluate("document.body.scrollWidth <= innerWidth"), f"Overflow at {width}px"
        find("#incident").click()
        expect(find("#time")).to_have_value("16")
        expect(find("#kpis strong").last).to_have_text("—")
        find("#recovery").click()
        find("#time").press("ArrowRight")
        expect(find("#clock")).to_have_text("00:33")
        find("#time").press("End")
        expect(find("#playback")).to_have_accessible_name("Replay")
        find("#reset").click()
        expect(find("#clock")).to_have_text("00:00")
    find("#speed").select_option("4")
    find("#time").fill("59")
    find("#playback").click()
    expect(find("#clock")).to_have_text("01:00")
    find('[data-scenario="late"]').click()
    find('[data-view="p95_ms"]').click()
    find("#log button").nth(1).click()
    find("#share").click()
    expect(find("#share")).to_have_text("Copied")
    link = page.evaluate("navigator.clipboard.readText()")
    assert link == url + "#scenario=late&t=12&view=p95_ms", link
    page.reload()
    expect(find('[data-scenario="late"]')).to_have_attribute("aria-pressed", "true")
    expect(find('[data-view="p95_ms"]')).to_have_attribute("aria-pressed", "true")
    expect(find("#time")).to_have_value("12")
    with page.expect_download() as event:
        find("footer a[download]").click()
    assert json.loads(event.value.path().read_text()) == traces
    print("Viewport, keyboard, playback, share link and download checks passed")


def main() -> None:
    traces = json.loads((WEB / "traces.json").read_text(encoding="utf-8"))
    with serve() as url, sync_playwright() as playwright:
        with playwright.chromium.launch(executable_path=os.getenv("CHROME_PATH")) as browser:
            page = browser.new_page(permissions=["clipboard-read", "clipboard-write"])
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.goto(url)
            expect(page.locator("#time")).to_have_value("35")
            controls(page, url, traces)
            page.set_viewport_size({"width": 1440, "height": 900})
            for scenario in traces["scenarios"]:
                sweep(page, scenario)
            assert not errors, errors


if __name__ == "__main__":
    main()
