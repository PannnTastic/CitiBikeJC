"""Capture and verify live map, OD bars, weekly heatmap and forecast time series."""
import os
import sys

from playwright.sync_api import sync_playwright


def capture(page, target, path):
    target.wait_for(timeout=120_000)
    target.scroll_into_view_if_needed()
    page.wait_for_timeout(2500)
    page.screenshot(path=path)
    print(f"SCREENSHOT {path}", flush=True)


def main(url, prefix):
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=os.getenv("CITIBIKE_BROWSER"))
        page = browser.new_page(viewport={"width": 1580, "height": 1160})
        page.goto(url, wait_until="domcontentloaded", timeout=120_000)
        page.get_by_text("Observasi PostgreSQL terbaru:", exact=False).wait_for(timeout=120_000)
        page.locator(".mapboxgl-canvas, .maplibregl-canvas").first.wait_for(timeout=120_000)
        page.wait_for_timeout(2500)
        page.screenshot(path=f"{prefix}_overview_map.png")
        print(f"SCREENSHOT {prefix}_overview_map.png", flush=True)
        page.get_by_role("tab", name="Pola perjalanan").click()
        capture(page, page.get_by_text("15 rute asal → tujuan teratas", exact=True), f"{prefix}_historical.png")
        page.get_by_role("tab", name="Jam sibuk mingguan").click()
        capture(page, page.locator(".heatmaplayer:visible").first, f"{prefix}_heatmap.png")
        page.get_by_role("tab", name="Akurasi model").click()
        series = page.get_by_role("heading", name="Prediksi vs kenyataan")
        capture(page, series, f"{prefix}_model.png")
        page.get_by_text("Kenyataan", exact=True).first.wait_for(timeout=30_000)
        browser.close()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
