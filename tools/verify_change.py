"""Check the incremental change request against a full re-run.

    python tools/verify_change.py

Builds a merged feed (original + late rows, in time order so nothing is late),
runs the full streaming pipeline over it with the change request's rules, and
compares every output with what  python -m nightshift.change  produced from the
checkpoint: answers, data-quality counts, incidents, sleeping cells, the
network series and every cell's 48-hour row.  Exits non-zero on any difference.
"""
import json
import os
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from nightshift.pipeline import load_config, run  # noqa: E402

req = json.load(open(os.path.join(ROOT, "change_request.json")))
cfg = load_config(os.path.join(ROOT, "config.json"))
cfg.update(req["set"])

with tempfile.TemporaryDirectory() as tmp:
    rows = []
    for path in ("data/kpi_5min.csv", req["late_rows"]):
        with open(os.path.join(ROOT, path)) as f:
            header = f.readline()
            rows += [ln if ln.endswith("\n") else ln + "\n" for ln in f if ln.strip()]
    rows.sort(key=lambda ln: (ln.split(",", 2)[1], int(ln.split(",", 1)[0])))   # by ts, then ingest_seq
    merged = os.path.join(tmp, "merged.csv")
    with open(merged, "w") as f:
        f.write(header)
        f.writelines(rows)
    full = run(merged, os.path.join(ROOT, "data/cells.csv"), os.path.join(ROOT, "data/maintenance.csv"),
               cfg, tmp, None, quiet=True)

inc = json.load(open(os.path.join(ROOT, "out", "results_after.json")))
TIMING = {"workers", "seconds", "stream_seconds", "rows_per_second"}
checks = {
    "answers": (full["answers"], inc["answers"]),
    "quality": ({k: v for k, v in full["quality"].items() if k not in TIMING},
                {k: v for k, v in inc["quality"].items() if k not in TIMING}),
    "incidents": (full["incidents"], inc["incidents"]),
    "sleeping": (full["sleeping"], inc["sleeping"]),
    "network_gb": (full["network_gb"], inc["network_gb"]),
    "cells_down": (full["cells_down"], inc["cells_down"]),
    "cells": (full["cells"], inc["cells"]),
    "scorecard": (full["scorecard"], inc["scorecard"]),
}
ok = True
for name, (a, b) in checks.items():
    same = a == b
    ok &= same
    print(f"{name:12s} {'same' if same else 'DIFFERENT'}")
print(f"\nA6 = {inc['answers']['A2_total_traffic_gb']}   A7 = {inc['answers']['A3_unplanned_incidents']}"
      f"   (full re-run: {full['answers']['A2_total_traffic_gb']} / {full['answers']['A3_unplanned_incidents']})")
sys.exit(0 if ok else 1)
