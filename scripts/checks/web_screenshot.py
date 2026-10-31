"""J09 visual check: render the Streamlit dashboard in headless Chromium (Playwright) and save screenshots
of each tab, so map/chart rendering is verified in a real browser engine (AppTest does not render JS).
Run inside mcr.microsoft.com/playwright/python on the compose network:
  python web_screenshot.py http://citibike-jc-full-web-1:8501 /out/prefix"""
import sys
import time

from playwright.sync_api import sync_playwright

url, out = sys.argv[1], sys.argv[2]
with sync_playwright() as p:
    b = p.chromium.launch()
    pg = b.new_page(viewport={"width": 1500, "height": 1100})
    pg.goto(url, wait_until="networkidle", timeout=120_000)
    pg.wait_for_selector("text=Peta stasiun Jersey City", timeout=120_000)
    time.sleep(12)                                   # let map tiles load
    n_map = pg.locator(".mapboxgl-canvas, .maplibregl-canvas").count()
    pg.screenshot(path=f"{out}_overview.png", full_page=False)
    pg.locator("text=Peta stasiun Jersey City").first.scroll_into_view_if_needed()
    time.sleep(3)
    pg.screenshot(path=f"{out}_overview_map.png")
    pg.get_by_role("tab", name="Historical Mobility").click()
    time.sleep(15)
    n_map2 = pg.locator(".mapboxgl-canvas, .maplibregl-canvas").count()
    pg.screenshot(path=f"{out}_historical.png")
    pg.get_by_role("tab", name="Model Evaluation").click()
    time.sleep(10)
    pg.screenshot(path=f"{out}_model.png")
    print(f"SCREENSHOT map_canvases_overview={n_map} map_canvases_after_historical={n_map2} files={out}_*.png")
    b.close()
