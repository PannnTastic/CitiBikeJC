"""Render the submission report with Chromium and rasterize its pages for inspection.

Requires playwright, a Chromium executable, and pymupdf in the Python environment.
"""
import argparse
import os
from pathlib import Path

import pymupdf
from playwright.sync_api import sync_playwright


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("html", type=Path)
    parser.add_argument("pdf", type=Path)
    parser.add_argument("preview_dir", type=Path)
    args = parser.parse_args()
    args.preview_dir.mkdir(parents=True, exist_ok=True)

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=os.getenv("CITIBIKE_BROWSER"))
        page = browser.new_page()
        page.goto(args.html.resolve().as_uri(), wait_until="networkidle")
        assert page.locator("img").count() >= 4
        assert page.locator("img").evaluate_all("(images) => images.every(img => img.complete && img.naturalWidth > 0)")
        page.pdf(path=args.pdf, prefer_css_page_size=True, print_background=True,
                 display_header_footer=True, header_template="<span></span>",
                 footer_template='<div style="font:8pt sans-serif;color:#41596a;width:100%;text-align:center">'
                                 'Citi Bike Jersey City · <span class="pageNumber"></span> / '
                                 '<span class="totalPages"></span></div>',
                 tagged=True)
        browser.close()

    with pymupdf.open(args.pdf) as pdf:
        print(f"PDF pages={len(pdf)} bytes={args.pdf.stat().st_size}")
        assert len(pdf) == 6, "Unexpected page count. Inspect page breaks."
        for page in pdf:
            content = page.get_text()
            size = page.rect
            assert 594 <= size.width <= 597 and 840 <= size.height <= 844
            assert len(content.strip()) > 600, f"Page {page.number + 1} could be blank or truncated"
            assert "\ufffd" not in content, f"Replacement character on page {page.number + 1}"
            page.get_pixmap(matrix=pymupdf.Matrix(1.15, 1.15)).save(args.preview_dir / f"page-{page.number + 1}.png")
            print(f"page={page.number + 1} chars={len(content)} first_line={content.splitlines()[0]}")


if __name__ == "__main__":
    main()
