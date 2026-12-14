"""Measure pipeline throughput (rows/second) for several worker counts.

    python tools/bench.py                # 1, 2 and 4 workers, 5 runs each
    python tools/bench.py --workers 1 4 --runs 3

Writes out/bench.json (the console shows it).  Throughput is end-to-end:
from the first line read to the last worker handing back its results.
"""
import argparse, json, os, platform, statistics, sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from nightshift.pipeline import load_config, run  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4])
ap.add_argument("--runs", type=int, default=5)
a = ap.parse_args()

res = []
tmp = os.path.join(ROOT, "out", ".bench")
for w in a.workers:
    rates = []
    for _ in range(a.runs):
        cfg = load_config(os.path.join(ROOT, "config.json")); cfg["workers"] = w
        r = run(os.path.join(ROOT, "data/kpi_5min.csv"), os.path.join(ROOT, "data/cells.csv"),
                os.path.join(ROOT, "data/maintenance.csv"), cfg, tmp, None, quiet=True)
        rates.append(r["quality"]["rows_per_second"])
    res.append(dict(workers=w, median_rows_per_second=int(statistics.median(rates)),
                    best=max(rates), worst=min(rates), runs=a.runs))
    print(f"{w} worker(s): median {int(statistics.median(rates)):>9,} rows/s  (min {min(rates):,}, max {max(rates):,})")

base = res[0]["median_rows_per_second"]
for x in res:
    x["speedup"] = round(x["median_rows_per_second"] / base, 2)
out = dict(rows=r["quality"]["rows_read"], cpus=os.cpu_count(), python=platform.python_version(),
           machine=platform.machine(), results=res)
with open(os.path.join(ROOT, "out", "bench.json"), "w") as f:
    json.dump(out, f, indent=2)
