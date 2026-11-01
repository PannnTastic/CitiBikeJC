"""J09: verify in a real browser that the live part refreshes WITHOUT page reload, and the map + GeoJSON button render.
  python web_autorefresh.py http://citibike-jc-full-web-1:8501 /out/prefix"""
import re
import sys
import time

from playwright.sync_api import sync_playwright

url, out = sys.argv[1], sys.argv[2]
with sync_playwright() as p:
    b = p.chromium.launch()
    pg = b.new_page(viewport={"width": 1500, "height": 1100})
    pg.goto(url, wait_until="networkidle", timeout=120_000)
    pg.wait_for_selector("text=Peta stasiun Jersey City", timeout=120_000)
    time.sleep(8)

    def probe():
        body = pg.inner_text("body")
        st = re.search(r"Status live:\s*(.*?)\n", body)
        wt = re.search(r"Waktu tampil:\s*(.*?)·", body)
        fetch = re.search(r"Fetch sukses terakhir \(observed_at\):\s*(.*?)·", body)
        return {"status": st.group(1).strip() if st else None, "waktu_tampil": wt.group(1).strip() if wt else None,
                "last_fetch": fetch.group(1).strip() if fetch else None,
                "map_canvases": pg.locator(".mapboxgl-canvas").count(),
                "geojson_button": pg.get_by_text("Unduh status stasiun saat ini (GeoJSON)").count()}
    a = probe()
    pg.screenshot(path=f"{out}_refresh_t0.png")
    time.sleep(135)                                  # > 2 fragment cycles, no reload
    bb = probe()
    pg.screenshot(path=f"{out}_refresh_t1.png")
    ok = a["waktu_tampil"] != bb["waktu_tampil"] and bb["map_canvases"] >= 1 and bb["geojson_button"] >= 1
    print("AUTOREFRESH", {"t0": a, "t1": bb, "refreshed_without_reload": ok})
    b.close()
    sys.exit(0 if ok else 1)
