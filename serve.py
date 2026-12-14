"""Console server with a live replay of the pipeline.

    python serve.py                      # http://localhost:8000
    PORT=10000 python serve.py           # what Render uses

Routes
    /                    the console (console/index.html + data.js)
    /health              liveness check
    /api/answers         out/answers.json (+ A6/A7 once the change request is applied)
    /api/change          the change request: A6, A7, late rows, incidents added/dropped
    /api/incidents       site incidents (JSON)        ?planned=true|false
    /api/sleeping        sleeping-cell suspects with evidence
    /api/scorecard       availability / drops / traffic by vendor and cluster
    /api/cells/<id>      one cell: stats, incidents, 48 h status string
    /api/whatif?key=value&...
                         rule lab: re-runs the pipeline with config overrides
                         (e.g. incident_min_intervals=3) and returns the new
                         answers next to the baseline, for the change request.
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
WHATIF_KEYS = {k: type(v) for k, v in CFG.items()
               if k not in ("workers", "batch_size", "prb_scale_by_vendor", "interval_minutes") and isinstance(v, (int, float, bool))}
WHATIF_CACHE = {}
_RESULTS = dict(mtime=None, data=None)


def change():
    """The change-request summary, if python -m nightshift.change has been run."""
    path = os.path.join(ROOT, "out", "answers_after.json")
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return json.load(f).get("change")


def results():
    """out/results.json, reloaded if the pipeline has been re-run."""
    path = os.path.join(ROOT, "out", "results.json")
    m = os.path.getmtime(path)
    if _RESULTS["mtime"] != m:
        with open(path) as f:
            _RESULTS.update(mtime=m, data=json.load(f))
    return _RESULTS["data"]


def parse_override(key, raw):
    t = WHATIF_KEYS[key]
    if t is bool:
        if raw.lower() not in ("true", "false", "1", "0"):
            raise ValueError(f"{key} must be true or false")
        return raw.lower() in ("true", "1")
    try:
        v = t(float(raw)) if t is int else float(raw)
    except ValueError:
        raise ValueError(f"{key} must be a number")
    if v < 0:
        raise ValueError(f"{key} must not be negative")
    return v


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
                body = json.load(f)
            chg = change()
            if chg:
                body["after_change"] = dict(A6_total_traffic_gb=chg["A6_total_traffic_gb"],
                                            A7_unplanned_incidents=chg["A7_unplanned_incidents"])
            return self._json(200, body)
        if u.path == "/api/change":
            chg = change()
            return self._json(200, chg) if chg else self._json(404, dict(error="change request not applied: run python -m nightshift.change"))
        if u.path == "/api/live":
            return self.live(parse_qs(u.query))
        if u.path == "/api/whatif":
            return self.whatif(parse_qs(u.query))
        if u.path == "/api/incidents":
            inc = results()["incidents"]
            pl = parse_qs(u.query).get("planned", [None])[0]
            if pl is not None:
                inc = [i for i in inc if i["planned"] == (pl.lower() == "true")]
            return self._json(200, inc)
        if u.path == "/api/sleeping":
            return self._json(200, results()["sleeping"])
        if u.path == "/api/scorecard":
            return self._json(200, results()["scorecard"])
        if u.path.startswith("/api/cells/"):
            cid = u.path.rsplit("/", 1)[1].upper()
            r = results()
            cell = next((c for c in r["cells"] if c["id"] == cid), None)
            if cell is None:
                return self._json(404, dict(error=f"no cell {cid}"))
            return self._json(200, dict(cell, start=r["meta"]["start"], interval_minutes=r["meta"]["interval_minutes"],
                                        incidents=[i for i in r["incidents"] if cid in i["cells"]],
                                        sleeping=[x for x in r["sleeping"] if x["cell_id"] == cid]))
        return super().do_GET()

    # ------------------------------------------------------------ rule lab
    def whatif(self, q):
        over = {}
        try:
            for k, v in q.items():
                if k not in WHATIF_KEYS:
                    return self._json(400, dict(error=f"unknown or locked key {k!r}", keys=sorted(WHATIF_KEYS)))
                over[k] = parse_override(k, v[0])
        except ValueError as ex:
            return self._json(400, dict(error=str(ex)))
        key = json.dumps(over, sort_keys=True)
        if key not in WHATIF_CACHE:
            if not LOCK.acquire(timeout=60):
                return self._json(429, dict(error="The server is busy with another run. Try again shortly."))
            try:
                cfg = dict(CFG, **over)
                with tempfile.TemporaryDirectory() as tmp:
                    r = run(os.path.join(DATA, "kpi_5min.csv"), os.path.join(DATA, "cells.csv"),
                            os.path.join(DATA, "maintenance.csv"), cfg, tmp, None, quiet=True)
                WHATIF_CACHE[key] = dict(answers=r["answers"], seconds=r["quality"]["seconds"],
                                         incidents=len(r["incidents"]),
                                         planned=r["quality"]["planned_incidents"])
            finally:
                LOCK.release()
        return self._json(200, dict(overrides=over, baseline=results()["answers"], **WHATIF_CACHE[key]))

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
