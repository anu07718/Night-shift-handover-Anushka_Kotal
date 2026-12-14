"""Console server with a live replay of the pipeline.

    python serve.py                      # http://localhost:8000
    PORT=10000 python serve.py           # what Render uses

Routes
    /                    the console (console/index.html + data.js)
    /health              liveness check
    /api/answers         out/answers.json
    /api/live?speed=&workers=
                         Server-Sent Events: runs the real streaming pipeline
                         against data/kpi_5min.csv, paced to `speed` feed
                         intervals per second, and pushes progress, every
                         incident and every sleeping-cell suspect as the
                         workers detect them, then the final answers.

Standard library only.  One replay runs at a time (the box may be small).
"""
import json
import os
import queue
import sys
import tempfile
import threading
from datetime import datetime, timezone
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)
from nightshift.pipeline import load_config, load_maintenance, run  # noqa: E402

CONSOLE = os.path.join(ROOT, "console")
DATA = os.path.join(ROOT, "data")
CFG = load_config(os.path.join(ROOT, "config.json"))
STEP = CFG["interval_minutes"] * 60
MAINT = load_maintenance(os.path.join(DATA, "maintenance.csv"), CFG["maintenance_tz_offset_minutes"])
LOCK = threading.Lock()


def iso(iv):
    return datetime.fromtimestamp(iv * STEP, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def window_for(site, s_iv, e_iv):
    s = datetime.fromtimestamp(s_iv * STEP, timezone.utc)
    e = datetime.fromtimestamp(e_iv * STEP, timezone.utc)
    for w in MAINT:
        if w["site_id"] == site and w["start_utc"] <= s and e <= w["end_utc"]:
            return w["ticket"]
    return None


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *a, **kw):
        super().__init__(*a, directory=CONSOLE, **kw)

    def log_message(self, fmt, *args):
        sys.stderr.write("%s %s\n" % (self.address_string(), fmt % args))

    def end_headers(self):
        if self.path.endswith(".js") or self.path in ("/", "/index.html"):
            self.send_header("Cache-Control", "no-cache")
        super().end_headers()

    def _json(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urlparse(self.path)
        if u.path == "/health":
            return self._json(200, dict(ok=True, live_busy=LOCK.locked()))
        if u.path == "/api/answers":
            with open(os.path.join(ROOT, "out", "answers.json")) as f:
                return self._json(200, json.load(f))
        if u.path == "/api/live":
            return self.live(parse_qs(u.query))
        return super().do_GET()

    # ------------------------------------------------------------ live replay
    def live(self, q):
        try:
            speed = min(600.0, max(2.0, float(q.get("speed", ["24"])[0])))
            workers = min(8, max(1, int(q.get("workers", ["4"])[0])))
        except ValueError:
            return self._json(400, dict(error="speed and workers must be numbers"))
        if not LOCK.acquire(blocking=False):
            return self._json(429, dict(error="A replay is already running. Try again in a minute."))

        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()

        out = queue.Queue()
        state = dict(gone=False, total=None)
        try:
            with open(os.path.join(DATA, "kpi_5min.csv"), "rb") as f:
                state["total"] = sum(1 for _ in f) - 1
        except OSError:
            pass

        def on_progress(rows, wm, secs):
            out.put(("progress", dict(rows=rows, total=state["total"], feed_time=iso(wm),
                                      seconds=round(secs, 2),
                                      rows_per_second=int(rows / secs) if secs > 0 else None)))
            return "fast" if state["gone"] else None

        def on_event(e):
            if e[0] == "incident":
                _, cell, site, s, en, n = e
                out.put(("incident", dict(cell_id=cell, site_id=site, start=iso(s), end=iso(en),
                                          minutes=(en - s) * CFG["interval_minutes"],
                                          window=window_for(site, s, en))))
            elif e[0] == "sleep":
                _, cell, site, s, en, n, expected = e
                out.put(("sleep", dict(cell_id=cell, site_id=site, start=iso(s), end=iso(en),
                                       readings=n, expected_gb=round(expected / CFG["bytes_per_gb"], 2))))

        def job():
            try:
                cfg = dict(CFG, workers=workers)
                with tempfile.TemporaryDirectory() as tmp:
                    r = run(os.path.join(DATA, "kpi_5min.csv"), os.path.join(DATA, "cells.csv"),
                            os.path.join(DATA, "maintenance.csv"), cfg, tmp, None, quiet=True,
                            speed=speed, on_progress=on_progress, on_event=on_event)
                out.put(("done", dict(answers=r["answers"], quality=r["quality"])))
            except Exception as ex:  # report, don't hang the client
                out.put(("error", dict(error=str(ex))))
            finally:
                out.put(None)
                LOCK.release()

        threading.Thread(target=job, daemon=True).start()
        self.close_connection = True
        while True:
            item = out.get()
            if item is None:
                break
            if state["gone"]:
                continue
            kind, data = item
            try:
                self.wfile.write(f"event: {kind}\ndata: {json.dumps(data)}\n\n".encode())
                self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                state["gone"] = True          # let the run finish fast and free the lock


def main():
    port = int(os.environ.get("PORT", "8000"))
    srv = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    print(f"console on http://localhost:{port}  (live replay at /api/live)", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
