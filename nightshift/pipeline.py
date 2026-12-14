"""Night-shift handover pipeline.

    python -m nightshift.pipeline [--kpi data/kpi_5min.csv] [--config config.json]

A single reader streams kpi_5min.csv one row at a time (the file is never
loaded whole), routes each row by cell to one of N worker processes, and
carries a watermark (the latest interval seen) so workers know when an
interval is final (R2).  When the feed ends the coordinator merges the
workers' results: site-level incidents (R5), planned/unplanned (R6),
network totals, sleeping-cell suspects, and the console data.
"""
import argparse
import csv
import json
import math
import multiprocessing as mp
import os
import time
import zlib
from datetime import datetime, timedelta, timezone

from .worker import INTERVALS_PER_DAY, run_worker

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def load_config(path):
    with open(path) as f:
        return json.load(f)


def load_cells(path):
    cells = {}
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            cells[r["cell_id"]] = r
    return cells


def load_maintenance(path, tz_minutes):
    tz = timezone(timedelta(minutes=tz_minutes))
    out = []
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            s = datetime.strptime(r["start_ist"], "%Y-%m-%d %H:%M").replace(tzinfo=tz)
            e = datetime.strptime(r["end_ist"], "%Y-%m-%d %H:%M").replace(tzinfo=tz)
            out.append(dict(r, start_utc=s.astimezone(timezone.utc), end_utc=e.astimezone(timezone.utc)))
    return out


def worker_of(cell_id, n):
    return zlib.crc32(cell_id.encode()) % n


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


# --------------------------------------------------------------------- feed
def stream(kpi_path, cfg, queues, rate=0.0):
    """Read the feed row by row; return counters."""
    n = len(queues)
    step = cfg["interval_minutes"] * 60
    bsize = cfg["batch_size"]
    bufs = [[] for _ in range(n)]
    ts_cache = {}
    route = {}
    watermark = None
    rows = 0
    with open(kpi_path, newline="") as f:
        rd = csv.reader(f)
        header = next(rd)
        ix = {h: i for i, h in enumerate(header)}
        I = [ix[k] for k in ("ingest_seq", "ts", "cell_id", "dl_bytes_total", "prb_util",
                              "rrc_conn", "drop_calls", "call_attempts", "avail_sec")]
        for raw in rd:
            rows += 1
            ts = raw[I[1]]
            iv = ts_cache.get(ts)
            if iv is None:
                dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                iv = ts_cache[ts] = int(dt.timestamp()) // step
            prb = raw[I[4]]
            row = (int(raw[I[0]]), iv, raw[I[2]], int(raw[I[3]]),
                   float(prb) if prb != "" else None,
                   int(raw[I[5]]), int(raw[I[6]]), int(raw[I[7]]), int(raw[I[8]]))
            if watermark is None or iv > watermark:
                watermark = iv
            cid = row[2]
            w = route.get(cid)
            if w is None:
                w = route[cid] = worker_of(cid, n)
            b = bufs[w]
            b.append(row)
            if len(b) >= bsize:
                queues[w].put((b, watermark))
                bufs[w] = []
            if rate:
                time.sleep(1.0 / rate)
    for w in range(n):
        queues[w].put((bufs[w], watermark))
        queues[w].put(None)
    return rows


# ------------------------------------------------------------- incidents
def site_incidents(cell_incidents, cells, maint, cfg, step):
    by_site = {}
    for ci in cell_incidents:
        by_site.setdefault(ci["site_id"], []).append(ci)
    touching = cfg["merge_touching_incidents"]
    merged = []
    for site, lst in by_site.items():
        lst.sort(key=lambda x: (x["start"], x["end"]))
        cur = None
        for ci in lst:
            if cur and (ci["start"] < cur["end"] or (touching and ci["start"] == cur["end"])):
                cur["end"] = max(cur["end"], ci["end"])
                cur["parts"].append(ci)
            else:
                if cur:
                    merged.append(cur)
                cur = dict(site_id=site, start=ci["start"], end=ci["end"], parts=[ci])
        merged.append(cur)

    out = []
    for m in sorted(merged, key=lambda x: (x["start"], x["site_id"])):
        s = datetime.fromtimestamp(m["start"] * step, timezone.utc)
        e = datetime.fromtimestamp(m["end"] * step, timezone.utc)
        win = None
        for w in maint:
            if w["site_id"] == m["site_id"] and w["start_utc"] <= s and e <= w["end_utc"]:
                win = w
                break
        overlap = [w["ticket"] for w in maint
                   if w["site_id"] == m["site_id"] and w["start_utc"] < e and s < w["end_utc"]]
        any_cell = cells[m["parts"][0]["cell_id"]]
        out.append(dict(
            site_id=m["site_id"], cluster=any_cell["cluster"], vendor=any_cell["vendor"],
            start=iso(s), end=iso(e), minutes=int((e - s).total_seconds() // 60),
            cells=sorted({p["cell_id"] for p in m["parts"]}),
            parts=[dict(cell_id=p["cell_id"],
                        start=iso(datetime.fromtimestamp(p["start"] * step, timezone.utc)),
                        end=iso(datetime.fromtimestamp(p["end"] * step, timezone.utc)),
                        intervals=p["n"]) for p in m["parts"]],
            planned=win is not None,
            ticket=win["ticket"] if win else None,
            activity=win["activity"] if win else None,
            overlapping_windows=overlap,
        ))
    for i, x in enumerate(out, 1):
        x["id"] = "INC-%03d" % i
    return out


# ------------------------------------------------------------------- main
def run(kpi, cells_path, maint_path, cfg, out_dir, console_dir, rate=0.0, quiet=False):
    t0 = time.time()
    step = cfg["interval_minutes"] * 60
    cells = load_cells(cells_path)
    maint = load_maintenance(maint_path, cfg["maintenance_tz_offset_minutes"])
    n = max(1, int(cfg["workers"]))

    parts = [dict() for _ in range(n)]
    for cid, c in cells.items():
        parts[worker_of(cid, n)][cid] = (c["site_id"], c["vendor"])

    ctx = mp.get_context("fork" if hasattr(os, "fork") else "spawn")
    outq = ctx.Queue()
    inqs = [ctx.Queue(maxsize=64) for _ in range(n)]
    procs = [ctx.Process(target=run_worker, args=(parts[i], cfg, inqs[i], outq), daemon=True)
             for i in range(n)]
    for p in procs:
        p.start()
    rows = stream(kpi, cfg, inqs, rate)
    results = [outq.get() for _ in range(n)]
    for p in procs:
        p.join()
    t_stream = time.time() - t0

    # ---- combine worker results
    stats = {}
    net = {}
    cell_out = []
    for r in results:
        for k, v in r["stats"].items():
            stats[k] = stats.get(k, 0) + v
        for iv, b in r["net_bytes"].items():
            net[iv] = net.get(iv, 0) + b
        cell_out.extend(r["cells"])
    cell_out.sort(key=lambda c: c["cell_id"])

    all_iv = [iv for c in cell_out for iv in c["grid"]]
    iv0, iv1 = min(all_iv), max(all_iv)
    n_iv = iv1 - iv0 + 1
    gb = cfg["bytes_per_gb"]

    cell_incidents = [dict(cell_id=c["cell_id"], site_id=c["site_id"], start=s, end=e, n=k)
                      for c in cell_out for (s, e, k) in c["incidents"]]
    incidents = site_incidents(cell_incidents, cells, maint, cfg, step)
    unplanned = [i for i in incidents if not i["planned"]]

    # traffic level per reading for the console map (0..9, global scale)
    vols = sorted(v for c in cell_out for v in c["vol"].values() if v > 0)
    cap = vols[int(len(vols) * 0.99)] if vols else 1

    def lvl(v):
        return "0" if v <= 0 else str(min(9, 1 + int(8 * v / cap)))

    # ---- per cell console rows
    console_cells = []
    missing = 0
    for c in cell_out:
        meta = cells[c["cell_id"]]
        decom_iv = None
        if meta["decommissioned_at"]:
            d = datetime.fromisoformat(meta["decommissioned_at"].replace("Z", "+00:00"))
            decom_iv = int(d.timestamp()) // step
        g, t = [], []
        for iv in range(iv0, iv1 + 1):
            code = c["grid"].get(iv)
            if code is None:
                if decom_iv is not None and iv >= decom_iv:
                    code = "X"
                else:
                    code = "M"
                    missing += 1
                t.append(" ")
            else:
                t.append(lvl(c["vol"][iv]))
            g.append(code)
        console_cells.append(dict(
            id=c["cell_id"], site=meta["site_id"], cluster=meta["cluster"], vendor=meta["vendor"],
            band=int(meta["band_mhz"]), status=meta["status"],
            decommissioned_at=meta["decommissioned_at"] or None, restarts=c["restarts"],
            gb=round(sum(c["vol"].values()) / gb, 3),
            grid="".join(g), traffic="".join(t)))

    # ---- sleeping cells with evidence
    sleeping = []
    for c in cell_out:
        for run in c["sleeps"]:
            meta = cells[c["cell_id"]]
            day = (run["start"] - iv0) // INTERVALS_PER_DAY
            d0 = iv0 + day * INTERVALS_PER_DAY
            y0 = d0 - INTERVALS_PER_DAY

            def series(src, base, scale=1.0):
                return [None if src.get(base + k) is None else round(src[base + k] / scale, 4)
                        for k in range(INTERVALS_PER_DAY)]

            in_run = [iv for iv in range(run["start"], run["end"] + 1) if iv in c["prb"]]
            prbs = [c["prb"][iv] for iv in in_run if c["prb"][iv] is not None]
            sleeping.append(dict(
                cell_id=c["cell_id"], site_id=meta["site_id"], cluster=meta["cluster"],
                vendor=meta["vendor"], band=int(meta["band_mhz"]),
                start=iso(datetime.fromtimestamp(run["start"] * step, timezone.utc)),
                end=iso(datetime.fromtimestamp((run["end"] + 1) * step, timezone.utc)),
                readings=run["n"], minutes=(run["end"] + 1 - run["start"]) * cfg["interval_minutes"],
                yesterday_busy_fraction=round(run["busy"] / run["n"], 3),
                expected_gb=round(run["expected"] / gb, 3),
                mean_prb_while_asleep=round(sum(prbs) / len(prbs), 2) if prbs else None,
                day_start=iso(datetime.fromtimestamp(d0 * step, timezone.utc)),
                run_offset=run["start"] - d0, run_len=run["end"] + 1 - run["start"],
                today_gb=series(c["vol"], d0, gb), yesterday_gb=series(c["vol"], y0, gb),
                today_rrc=series(c["rrc"], d0), yesterday_rrc=series(c["rrc"], y0),
            ))
    sleeping.sort(key=lambda s: (s["start"], s["cell_id"]))

    answers = dict(
        A1_clean_readings=stats["clean"],
        A2_total_traffic_gb=round(stats["bytes"] / gb, 2),
        A3_unplanned_incidents=len(unplanned),
        A4_mean_prb_pct=round(stats["prb_sum"] / stats["prb_n"], 2),
        A5_sleeping_cells=sorted({s["cell_id"] for s in sleeping}),
    )
    quality = dict(
        rows_read=rows, clean_readings=stats["clean"], duplicate_rows_dropped=stats["duplicates"],
        rows_later_than_allowed=stats["too_late"], unknown_cells=stats["unknown_cell"],
        prb_empty=stats["prb_empty"], counter_restarts=sum(c["restarts"] for c in cell_out),
        missing_readings=missing, cell_incidents=len(cell_incidents),
        site_incidents=len(incidents), planned_incidents=len(incidents) - len(unplanned),
        decommissioned_cells=sum(1 for c in cells.values() if c["status"] == "decommissioned"),
        workers=n, seconds=round(time.time() - t0, 2), stream_seconds=round(t_stream, 2),
    )
    result = dict(
        meta=dict(generated=iso(datetime.now(timezone.utc)), start=iso(datetime.fromtimestamp(iv0 * step, timezone.utc)),
                  intervals=n_iv, interval_minutes=cfg["interval_minutes"], config=cfg,
                  traffic_level_cap_gb=round(cap / gb, 4)),
        answers=answers, quality=quality,
        network_gb=[round(net.get(iv, 0) / gb, 4) for iv in range(iv0, iv1 + 1)],
        incidents=incidents, sleeping=sleeping,
        maintenance=[dict(ticket=w["ticket"], site_id=w["site_id"], activity=w["activity"],
                          start_ist=w["start_ist"], end_ist=w["end_ist"],
                          start=iso(w["start_utc"]), end=iso(w["end_utc"]),
                          incident=next((i["id"] for i in incidents if i["ticket"] == w["ticket"]), None))
                     for w in maint],
        cells=console_cells,
    )

    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, "answers.json"), "w") as f:
        json.dump(dict(answers=answers, quality=quality), f, indent=2)
    with open(os.path.join(out_dir, "results.json"), "w") as f:
        json.dump(result, f, separators=(",", ":"))
    if console_dir:
        with open(os.path.join(console_dir, "data.js"), "w") as f:
            f.write("window.NIGHTSHIFT=")
            json.dump(result, f, separators=(",", ":"))
            f.write(";\n")
    if not quiet:
        print(json.dumps(dict(answers=answers, quality=quality), indent=2))
    return result


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--kpi", default=os.path.join(ROOT, "data", "kpi_5min.csv"))
    ap.add_argument("--cells", default=os.path.join(ROOT, "data", "cells.csv"))
    ap.add_argument("--maintenance", default=os.path.join(ROOT, "data", "maintenance.csv"))
    ap.add_argument("--config", default=os.path.join(ROOT, "config.json"))
    ap.add_argument("--out", default=os.path.join(ROOT, "out"))
    ap.add_argument("--console", default=os.path.join(ROOT, "console"),
                    help="directory to write data.js for the console ('' to skip)")
    ap.add_argument("--workers", type=int, help="override config workers")
    ap.add_argument("--rate", type=float, default=0.0,
                    help="replay as a live feed at this many rows/second (0 = as fast as possible)")
    a = ap.parse_args()
    cfg = load_config(a.config)
    if a.workers:
        cfg["workers"] = a.workers
    run(a.kpi, a.cells, a.maintenance, cfg, a.out, a.console, a.rate)


if __name__ == "__main__":
    main()
