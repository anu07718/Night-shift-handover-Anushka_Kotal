"""Export the full Night Desk report (all readings, charts, graphs, tables) to PDF.

    python tools/export_pdf.py
    python tools/export_pdf.py --view after --out out/Full_Report_After.pdf

Uses a local headless Chromium-based browser (Chrome / Edge) to render
console/index.html?theme=light&print=full into an A4 PDF with every
reading, KPI tile, timeline, traffic graph, sleeping-cell chart, 480-cell
map, incident table, scorecard, and handover note.  Standard library only.
"""
import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def find_browser():
    candidates = [
        shutil.which("chrome"),
        shutil.which("google-chrome"),
        shutil.which("chromium"),
        shutil.which("chromium-browser"),
        shutil.which("msedge"),
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    ]
    for c in candidates:
        if c and os.path.exists(c):
            return c
    return None


def export_pdf(out_path: Path, view: str = "before", tz: str = "UTC"):
    browser = find_browser()
    if not browser:
        raise SystemExit(
            "No headless Chrome or Edge browser found. You can still open "
            "console/index.html in any browser and click 'Full Report PDF'."
        )
    console_html = (ROOT / "console" / "index.html").resolve()
    if not console_html.exists():
        raise SystemExit(f"Missing {console_html}")

    out_path = out_path.resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    url = f"{console_html.as_uri()}?theme=light&print=full&view={view}&tz={tz}"
    cmd = [
        browser,
        "--headless=new",
        "--disable-gpu",
        "--no-sandbox",
        "--no-pdf-header-footer",
        "--allow-file-access-from-files",
        "--virtual-time-budget=3000",
        f"--print-to-pdf={out_path}",
        url,
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0 or not out_path.exists():
        raise SystemExit(f"PDF export failed (exit {res.returncode}): {res.stderr.strip()}")
    print(f"Wrote {out_path} ({out_path.stat().st_size:,} bytes)")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default=str(ROOT / "docs" / "Full_Report.pdf"), help="Output PDF path")
    ap.add_argument("--view", choices=["before", "after"], default="before", help="Original night or after change request")
    ap.add_argument("--tz", choices=["UTC", "IST"], default="UTC", help="Time zone for timestamps")
    a = ap.parse_args()
    export_pdf(Path(a.out), a.view, a.tz)


if __name__ == "__main__":
    main()
