"""Check that a single browser session displays advancing PostgreSQL observations."""
import argparse
import os
import json
import time
from datetime import datetime, timezone

from playwright.sync_api import sync_playwright


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url")
    parser.add_argument("prefix")
    parser.add_argument("--duration", type=int, default=135)
    parser.add_argument("--interval", type=int, default=30)
    args = parser.parse_args()
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=os.getenv("CITIBIKE_BROWSER"))
        page = browser.new_page(viewport={"width": 1500, "height": 1100})
        page.goto(args.url, wait_until="domcontentloaded", timeout=120_000)
        observation = page.get_by_text("Observasi PostgreSQL terbaru:", exact=False)
        observation.wait_for(timeout=120_000)
        page.locator(".mapboxgl-canvas, .maplibregl-canvas").first.wait_for(timeout=120_000)
        page.screenshot(path=f"{args.prefix}_refresh_t0.png")

        previous = None
        changes = 0
        start = time.monotonic()
        while True:
            checked = datetime.now(timezone.utc)
            stamp = datetime.fromisoformat(observation.inner_text().split(": ", 1)[1].strip())
            if previous is not None:
                assert stamp >= previous, f"Dashboard observation regressed: {stamp} < {previous}"
                changes += int(stamp > previous)
            previous = stamp
            age_s = (checked - stamp).total_seconds()
            print(json.dumps({"checked_at": checked.isoformat(), "dashboard_observed_at": stamp.isoformat(),
                              "age_seconds": round(age_s, 1)}), flush=True)
            assert -5 <= age_s <= 300, f"Dashboard observation age out of bounds: {age_s:.1f}s"
            remaining = args.duration - (time.monotonic() - start)
            if remaining <= 0:
                break
            page.wait_for_timeout(min(args.interval, remaining) * 1000)

        page.screenshot(path=f"{args.prefix}_refresh_t1.png")
        canvas_count = page.locator(".mapboxgl-canvas, .maplibregl-canvas").count()
        assert changes >= max(1, args.duration // 180), f"Too few distinct observations: {changes}"
        assert canvas_count >= 1, "No map canvas was rendered"
        assert page.get_by_text("Unduh status stasiun saat ini (GeoJSON)").count() >= 1
        print(json.dumps({"elapsed_seconds": round(time.monotonic() - start, 1),
                          "advances_without_reload": changes, "map_canvases": canvas_count, "exit_code": 0}))
        browser.close()


if __name__ == "__main__":
    main()
