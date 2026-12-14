"""Independent batch re-computation of A1-A4 with pandas (loads the whole file,
so it is NOT the pipeline - it only exists to check the streaming answers).

    python tools/crosscheck.py
"""
import json, os, sys
import numpy as np, pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
cfg = json.load(open(os.path.join(ROOT, "config.json")))
k = pd.read_csv(os.path.join(ROOT, "data/kpi_5min.csv"))
c = pd.read_csv(os.path.join(ROOT, "data/cells.csv"))
m = pd.read_csv(os.path.join(ROOT, "data/maintenance.csv"))

k = k.sort_values("ingest_seq").drop_duplicates(["cell_id", "ts"], keep="last")          # R1
k["t"] = pd.to_datetime(k.ts)
k = k.sort_values(["cell_id", "t"]).merge(c[["cell_id", "site_id", "vendor"]], on="cell_id")
prev = k.groupby("cell_id").dl_bytes_total.shift()
k["vol"] = np.where(prev.isna(), 0, np.where(k.dl_bytes_total < prev, k.dl_bytes_total, k.dl_bytes_total - prev))  # R3
scale = k.vendor.map(cfg["prb_scale_by_vendor"]).fillna(1)
prb = (k.prb_util * scale).mean()                                                          # R7

F = pd.Timedelta(minutes=5)
d = k[k.avail_sec == 0].copy()                                                             # R4
d["run"] = (d.groupby("cell_id").t.diff() != F).cumsum()
r = d.groupby("run").agg(site=("site_id", "first"), s=("t", "min"), e=("t", "max"), n=("t", "size"))
r = r[r.n >= 2]; r["e"] += F                                                               # R5
merged = []
for site, g in r.sort_values("s").groupby("site"):
    cur = None
    for _, x in g.iterrows():
        if cur and x.s < cur[2]:
            cur[2] = max(cur[2], x.e)
        else:
            cur and merged.append(cur); cur = [site, x.s, x.e]
    merged.append(cur)
m["ws"] = pd.to_datetime(m.start_ist).dt.tz_localize("Asia/Kolkata").dt.tz_convert("UTC")
m["we"] = pd.to_datetime(m.end_ist).dt.tz_localize("Asia/Kolkata").dt.tz_convert("UTC")
unplanned = sum(not ((m.site_id == s) & (m.ws <= a) & (b <= m.we)).any() for s, a, b in merged)  # R6

mine = dict(A1_clean_readings=len(k), A2_total_traffic_gb=round(k.vol.sum() / cfg["bytes_per_gb"], 2),
            A3_unplanned_incidents=int(unplanned), A4_mean_prb_pct=round(prb, 2))
theirs = json.load(open(os.path.join(ROOT, "out/answers.json")))["answers"]
ok = True
for key, v in mine.items():
    same = v == theirs[key]; ok &= same
    print(f"{key:26s} batch={v!s:>12}  pipeline={theirs[key]!s:>12}  {'OK' if same else 'MISMATCH'}")
sys.exit(0 if ok else 1)
