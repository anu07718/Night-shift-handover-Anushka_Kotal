"""Apply a change request without re-reading the feed.

    python -m nightshift.change                       # uses change_request.json
    python -m nightshift.change --late data/kpi_late.csv --set incident_min_intervals=3

The normal run (python -m nightshift.pipeline) leaves a checkpoint in
out/state: every cell's results, plus its clean readings in per-worker files
with an index by cell.  This step then:

  1. streams only the late file, one row at a time;
  2. loads from the checkpoint only the cells those rows touch, merges the late
     rows into them with R1 (highest ingest_seq wins, so a late row may fill a
     gap or replace a reading), and re-runs those cells through the same Worker
     code as the live pipeline;
  3. applies the new incident rule to every cell as a filter over the down runs
     the checkpoint already holds (every run of any length was kept), so no
     cell has to be re-read for it;
  4. rebuilds incidents, answers and console data with the same code as the
     normal run, and writes them next to the originals:
     out/answers_after.json, out/results_after.json, console/data_after.js.

If a change touches a rule that is decided per reading (e.g. what counts as
down, PRB scaling, sleeping-cell thresholds), every cell is re-processed from
the checkpoint instead.  The feed itself is still not read again.
"""
import argparse
import json
import os
import pickle
import time

from .pipeline import (ROOT, assemble, load_cells, load_config, load_maintenance, read_header,
                       site_incidents)
from .worker import Worker

# Rules applied while a reading is processed: changing one means re-processing
# every cell from the checkpoint (still no feed re-read).
PER_READING_KEYS = ("interval_minutes", "prb_scale_by_vendor", "down_avail_sec",
                    "missing_row_breaks_down_run", "sleep_full_avail_sec",
                    "sleep_min_intervals", "sleep_min_baseline_busy_fraction")


def load_readings(state_dir, index, cell_id):
    """Seek straight to one cell's readings in its worker's checkpoint file."""
    fname, off, length = index[cell_id]
    with open(os.path.join(state_dir, fname), "rb") as f:
        f.seek(off)
        return pickle.loads(f.read(length))


def contribution(c):
    """What one cell adds to the global counters."""
    return dict(clean=c["n"], bytes=sum(c["vol"].values()), prb_sum=c["prb_sum"], prb_n=c["prb_n"],
                prb_empty=sum(1 for v in c["prb"].values() if v is None))


def key(i):
    return (i["site_id"], i["start"], i["end"])


def apply_change(late_path, overrides, cfg_path, cells_path, maint_path, state_dir, out_dir, console_dir,
                 quiet=False):
    t0 = time.perf_counter()
    summary_path = os.path.join(state_dir, "summary.pkl")
    if not os.path.exists(summary_path):
        raise SystemExit("No checkpoint in %s: run  python -m nightshift.pipeline  first." % state_dir)
    with open(summary_path, "rb") as f:
        st = pickle.load(f)

    old_cfg = st["cfg"]
    cfg = dict(load_config(cfg_path))
    cfg["workers"] = old_cfg.get("workers", cfg["workers"])
    cfg.update(overrides)
    cells = load_cells(cells_path)
    maint = load_maintenance(maint_path, cfg["maintenance_tz_offset_minutes"])
    step = cfg["interval_minutes"] * 60

    # ---- 1. stream the late rows (only this file is read)
    ix = read_header(late_path)
    parser = Worker({}, cfg, ix)
    late, late_rows, malformed, unknown = {}, 0, 0, 0
    with open(late_path, newline="") as f:
        f.readline()
        for line in f:
            if not line.strip():
                continue
            late_rows += 1
            try:
                r = parser.parse(line)
            except (ValueError, IndexError):
                malformed += 1
                continue
            if r[2] not in cells:
                unknown += 1
                continue
            late.setdefault(r[2], []).append(r)

    # ---- 2. re-process only the cells the late rows touch
    by_id = {c["cell_id"]: c for c in st["cells"]}
    rule_change = [k for k in PER_READING_KEYS if old_cfg.get(k) != cfg.get(k)]
    targets = sorted(by_id) if rule_change else sorted(late)
    stats, net = dict(st["stats"]), dict(st["net"])
    stats["rows"] += late_rows
    stats["malformed"] += malformed
    stats["unknown_cell"] += unknown
    fills = replaced = stale = 0
    restarts_before = sum(c["restarts"] for c in st["cells"])
    for cid in targets:
        old = by_id[cid]
        readings = load_readings(state_dir, st["index"], cid)
        have = {r[1]: r[0] for r in readings}
        for r in late.get(cid, []):
            if r[1] not in have:
                fills += 1
            elif r[0] > have[r[1]]:
                replaced += 1
            else:
                stale += 1
        meta = cells[cid]
        w = Worker({cid: (meta["site_id"], meta["vendor"])}, cfg)
        w.ingest(readings + late.get(cid, []), None)      # R1 decides, inside the worker
        res = w.finish()
        new = res["cells"][0]
        stats["duplicates"] += res["stats"]["duplicates"]
        a, b = contribution(old), contribution(new)
        for k in a:
            stats[k] += b[k] - a[k]
        for iv, v in old["vol"].items():
            net[iv] -= v
        for iv, v in new["vol"].items():
            net[iv] = net.get(iv, 0) + v
        by_id[cid] = new

    # ---- 3. the new incident rule, as a filter over the kept down runs
    n_min = cfg["incident_min_intervals"]
    cell_out = []
    for cid in sorted(by_id):
        c = dict(by_id[cid])
        c["incidents"] = [r for r in c["runs"] if r[2] >= n_min]
        cell_out.append(c)

    # ---- 4. before/after comparison and outputs
    old_maint = load_maintenance(maint_path, old_cfg["maintenance_tz_offset_minutes"])
    old_incidents = site_incidents(
        [dict(cell_id=c["cell_id"], site_id=c["site_id"], start=s, end=e, n=k)
         for c in st["cells"] for (s, e, k) in c["incidents"]], cells, old_maint, old_cfg, step)
    seconds = time.perf_counter() - t0
    timing = dict(workers=cfg["workers"], seconds=round(seconds, 3), stream_seconds=None, rows_per_second=None)

    # assemble() needs the incidents first to diff them; run it once quietly
    # without writing, then once more with the change summary attached.
    new_incidents = site_incidents(
        [dict(cell_id=c["cell_id"], site_id=c["site_id"], start=s, end=e, n=k)
         for c in cell_out for (s, e, k) in c["incidents"]], cells, maint, cfg, step)
    old_keys, new_keys = {key(i): i for i in old_incidents}, {key(i): i for i in new_incidents}

    def brief(i):
        return dict(site_id=i["site_id"], start=i["start"], end=i["end"], minutes=i["minutes"],
                    cells=i["cells"], planned=i["planned"], ticket=i["ticket"],
                    intervals=max(p["intervals"] for p in i["parts"]))

    with open(os.path.join(out_dir, "answers.json")) as f:
        before = json.load(f)["answers"]
    gb = cfg["bytes_per_gb"]
    change = dict(
        description="Late rows applied with R1, and an incident now needs %d down intervals in a row." % n_min,
        late_file=os.path.basename(late_path), late_rows=late_rows, filled_gaps=fills,
        replaced_readings=replaced, ignored_older_rows=stale, malformed_rows=malformed, unknown_cells=unknown,
        late_cells=sorted(late), cells_reprocessed=len(targets), cells_total=len(by_id),
        feed_rows_reread=0, per_reading_rules_changed=rule_change,
        config_changes={k: [old_cfg.get(k), cfg.get(k)] for k in cfg if old_cfg.get(k) != cfg.get(k)
                        and k != "workers"},
        seconds=round(seconds, 3),
        before=dict(A1=before["A1_clean_readings"], A2=before["A2_total_traffic_gb"],
                    A3=before["A3_unplanned_incidents"], A4=before["A4_mean_prb_pct"],
                    A5=before["A5_sleeping_cells"]),
        traffic_added_gb=round((stats["bytes"] - st["stats"]["bytes"]) / gb, 2),
        counter_restarts_added=sum(c["restarts"] for c in cell_out) - restarts_before,
        incidents_added=[brief(i) for k, i in new_keys.items() if k not in old_keys],
        incidents_removed=[brief(i) for k, i in old_keys.items() if k not in new_keys],
    )
    result = assemble(cell_out, stats, net, st["rows"] + late_rows, cells, maint, cfg, timing,
                      out_dir, console_dir, quiet=True, extra=dict(change=change),
                      data_var="NIGHTSHIFT_AFTER", data_file="data_after.js",
                      answers_file="answers_after.json", results_file="results_after.json")
    ans = result["answers"]
    change.update(A6_total_traffic_gb=ans["A2_total_traffic_gb"], A7_unplanned_incidents=ans["A3_unplanned_incidents"])
    result["change"] = change
    # write once more so the files carry A6/A7 in the change summary
    with open(os.path.join(out_dir, "answers_after.json"), "w") as f:
        json.dump(dict(answers=ans, quality=result["quality"], change=change), f, indent=2)
    with open(os.path.join(out_dir, "results_after.json"), "w") as f:
        json.dump(result, f, separators=(",", ":"))
    if console_dir:
        with open(os.path.join(console_dir, "data_after.js"), "w") as f:
            f.write("window.NIGHTSHIFT_AFTER=")
            json.dump(result, f, separators=(",", ":"))
            f.write(";\n")
    if not quiet:
        print(json.dumps(dict(
            A6_total_traffic_gb=change["A6_total_traffic_gb"],
            A7_unplanned_incidents=change["A7_unplanned_incidents"],
            late_rows=late_rows, filled_gaps=fills, replaced_readings=replaced, ignored_older_rows=stale,
            cells_reprocessed=len(targets), feed_rows_reread=0, seconds=change["seconds"],
            incidents_added=[f'{i["site_id"]} {i["start"]}-{i["end"]}' for i in change["incidents_added"]],
            incidents_removed=[f'{i["site_id"]} {i["start"]}-{i["end"]}' for i in change["incidents_removed"]],
            answers_after=ans), indent=2))
    return result


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--request", default=os.path.join(ROOT, "change_request.json"),
                    help="change request file: late rows + rule overrides")
    ap.add_argument("--late", help="late rows CSV (overrides the request file)")
    ap.add_argument("--set", action="append", default=[], metavar="KEY=VALUE",
                    help="rule override (overrides the request file; value parsed as JSON)")
    ap.add_argument("--config", default=os.path.join(ROOT, "config.json"))
    ap.add_argument("--cells", default=os.path.join(ROOT, "data", "cells.csv"))
    ap.add_argument("--maintenance", default=os.path.join(ROOT, "data", "maintenance.csv"))
    ap.add_argument("--state", default=os.path.join(ROOT, "out", "state"))
    ap.add_argument("--out", default=os.path.join(ROOT, "out"))
    ap.add_argument("--console", default=os.path.join(ROOT, "console"))
    a = ap.parse_args()
    req = {}
    if os.path.exists(a.request):
        with open(a.request) as f:
            req = json.load(f)
    late = a.late or os.path.join(ROOT, req.get("late_rows", "data/kpi_late.csv"))
    overrides = dict(req.get("set", {}))
    known = load_config(a.config)
    for kv in a.set:
        k, _, v = kv.partition("=")
        if k not in known:
            ap.error(f"unknown config key {k!r}; known: {', '.join(known)}")
        try:
            overrides[k] = json.loads(v)
        except json.JSONDecodeError:
            overrides[k] = v
    apply_change(late, overrides, a.config, a.cells, a.maintenance, a.state, a.out, a.console or None)


if __name__ == "__main__":
    main()
