"""Rule tests on a tiny synthetic feed.  Run: python -m unittest -v"""
import csv, json, os, tempfile, unittest
from nightshift.pipeline import load_config, run
from nightshift.change import apply_change

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HDR = ["ingest_seq", "ts", "cell_id", "dl_bytes_total", "prb_util", "rrc_conn",
       "drop_calls", "call_attempts", "avail_sec"]


def ts(i):  # interval i after 2026-12-07 00:00Z
    return "2026-12-07T%02d:%02d:00Z" % (i * 5 // 60, i * 5 % 60)


class Rules(unittest.TestCase):
    def build(self, rows, maint=(), cells=None, **cfg_over):
        d = tempfile.mkdtemp()
        cells = cells or [("S1-1", "S1", "ALPHA"), ("S1-2", "S1", "ALPHA"), ("S2-1", "S2", "CHARLIE")]
        with open(os.path.join(d, "cells.csv"), "w", newline="") as f:
            w = csv.writer(f); w.writerow(["cell_id", "site_id", "cluster", "vendor", "band_mhz", "status", "decommissioned_at"])
            for cid, site, v in cells:
                w.writerow([cid, site, "CL-01", v, 700, "active", ""])
        with open(os.path.join(d, "maint.csv"), "w", newline="") as f:
            w = csv.writer(f); w.writerow(["ticket", "site_id", "activity", "start_ist", "end_ist"])
            w.writerows(maint)
        with open(os.path.join(d, "kpi.csv"), "w", newline="") as f:
            w = csv.writer(f); w.writerow(HDR)
            for seq, r in enumerate(rows, 1):
                w.writerow([seq] + list(r))
        cfg = load_config(os.path.join(ROOT, "config.json"))
        cfg.update(workers=2, batch_size=3, **cfg_over)
        return run(os.path.join(d, "kpi.csv"), os.path.join(d, "cells.csv"),
                   os.path.join(d, "maint.csv"), cfg, os.path.join(d, "out"), None, quiet=True)

    def test_dedupe_and_traffic(self):
        rows = [
            (ts(0), "S1-1", 1000, 50, 1, 0, 1, 300),
            (ts(1), "S1-1", 3000, 50, 1, 0, 1, 300),
            (ts(1), "S1-1", 4000, 50, 1, 0, 1, 300),   # duplicate, higher seq wins
            (ts(3), "S1-1", 500, 50, 1, 0, 1, 300),    # restart: volume = reading
            (ts(2), "S1-1", 4500, 50, 1, 0, 1, 300),   # late row, before restart
        ]
        r = self.build(rows)
        self.assertEqual(r["answers"]["A1_clean_readings"], 4)
        # 0 + (4000-1000) + (4500-4000) + 500
        self.assertEqual(r["answers"]["A2_total_traffic_gb"], round(4000 / 1e9, 2))
        self.assertEqual(r["quality"]["counter_restarts"], 1)

    def test_prb_scaling_and_empty(self):
        rows = [(ts(0), "S1-1", 0, 40, 1, 0, 1, 300), (ts(0), "S2-1", 0, 0.6, 1, 0, 1, 300),
                (ts(1), "S1-1", 0, "", 1, 0, 1, 300)]
        r = self.build(rows)
        self.assertEqual(r["answers"]["A4_mean_prb_pct"], 50.0)

    def test_incidents_merge_and_planned(self):
        rows = []
        for i in range(12):
            a1 = 0 if 2 <= i <= 4 else 300         # S1-1 down 3 intervals
            a2 = 0 if 4 <= i <= 6 else 300         # S1-2 overlaps -> same incident
            a3 = 0 if i in (2, 8, 9) else 300      # S2-1 single (no) + pair (yes)
            rows += [(ts(i), "S1-1", i, 1, 1, 0, 1, a1), (ts(i), "S1-2", i, 1, 1, 0, 1, a2),
                     (ts(i), "S2-1", i, 1, 1, 0, 1, a3)]
        # S2 window 05:30-06:30 IST = 00:00-01:00 UTC covers intervals 8-9
        r = self.build(rows, maint=[("CHG-1", "S2", "x", "2026-12-07 05:30", "2026-12-07 06:30")])
        inc = r["incidents"]
        self.assertEqual(len(inc), 2)
        self.assertEqual(sorted(inc[0]["cells"]), ["S1-1", "S1-2"])
        self.assertEqual([i["planned"] for i in inc], [False, True])
        self.assertEqual(r["answers"]["A3_unplanned_incidents"], 1)

    def test_missing_row_is_not_down(self):
        rows = [(ts(0), "S1-1", 0, 1, 1, 0, 1, 0), (ts(2), "S1-1", 0, 1, 1, 0, 1, 0)]
        self.assertEqual(len(self.build(rows)["incidents"]), 0)

    def test_window_partly_outside_is_unplanned(self):
        rows = [(ts(i), "S1-1", 0, 1, 1, 0, 1, 0 if i in (11, 12) else 300) for i in range(14)]
        # window 00:00-01:00 UTC ends at interval 12; incident runs to 13 -> not fully inside
        r = self.build(rows, maint=[("CHG-1", "S1", "x", "2026-12-07 05:30", "2026-12-07 06:30")])
        self.assertEqual(r["answers"]["A3_unplanned_incidents"], 1)


    def test_change_request_incremental_matches_full_run(self):
        """Late rows (gap fill + replacement) and a stricter R5, applied from the
        checkpoint, must give exactly what a full run over all rows gives."""
        d = tempfile.mkdtemp()
        with open(os.path.join(d, "cells.csv"), "w", newline="") as f:
            w = csv.writer(f); w.writerow(["cell_id", "site_id", "cluster", "vendor", "band_mhz", "status", "decommissioned_at"])
            w.writerows([["A-1", "A", "CL-01", "ALPHA", 700, "active", ""], ["B-1", "B", "CL-01", "ALPHA", 700, "active", ""]])
        with open(os.path.join(d, "maint.csv"), "w", newline="") as f:
            csv.writer(f).writerow(["ticket", "site_id", "activity", "start_ist", "end_ist"])
        main, late = [], []
        for i in range(40):
            a = 0 if i in (5, 6, 7) else 300                 # A-1: interval 6 is missing, filled late -> run of 3
            b = 0 if i in (20, 21) else 300                  # B-1: run of 2 -> not an incident under the new rule
            if i != 6:
                main.append((ts(i), "A-1", 1000 * i, 10, 1, 0, 1, a))
            main.append((ts(i), "B-1", 1000 * i, 10, 1, 0, 1, b))
        late.append((ts(6), "A-1", 6000, 10, 0, 0, 0, 0))   # fills the gap
        late.append((ts(39), "B-1", 99000, 10, 1, 0, 1, 300))   # replaces the last reading
        def write(path, rows, seq0):
            with open(path, "w", newline="") as f:
                w = csv.writer(f); w.writerow(HDR)
                for k, r in enumerate(rows):
                    w.writerow([seq0 + k] + list(r))
        write(os.path.join(d, "kpi.csv"), main, 1)
        write(os.path.join(d, "late.csv"), late, 10000)
        cfg_path = os.path.join(d, "config.json")
        cfg = load_config(os.path.join(ROOT, "config.json")); cfg.update(workers=2, batch_size=3)
        with open(cfg_path, "w") as f:
            json.dump(cfg, f)
        cells, maint = os.path.join(d, "cells.csv"), os.path.join(d, "maint.csv")
        before = run(os.path.join(d, "kpi.csv"), cells, maint, cfg, d, None, quiet=True, state_dir=os.path.join(d, "state"))
        self.assertEqual(before["answers"]["A3_unplanned_incidents"], 1)          # only B-1's pair
        after = apply_change(os.path.join(d, "late.csv"), {"incident_min_intervals": 3}, cfg_path, cells, maint,
                             os.path.join(d, "state"), d, None, quiet=True)
        cfg3 = dict(cfg, incident_min_intervals=3)
        # In the merged file the late rows must still win R1: give them the higher seqs.
        rows = [(r, 1 + k) for k, r in enumerate(main)] + [(r, 10000 + k) for k, r in enumerate(late)]
        rows.sort(key=lambda x: (x[0][0], x[1]))
        with open(os.path.join(d, "all.csv"), "w", newline="") as f:
            w = csv.writer(f); w.writerow(HDR)
            for r, seq in rows:
                w.writerow([seq] + list(r))
        full = run(os.path.join(d, "all.csv"), cells, maint, cfg3, os.path.join(d, "full"), None, quiet=True)
        self.assertEqual(after["answers"], full["answers"])
        self.assertEqual(after["incidents"], full["incidents"])
        self.assertEqual(after["cells"], full["cells"])
        self.assertEqual(after["answers"]["A3_unplanned_incidents"], 1)           # now A-1's run of 3
        self.assertEqual(after["incidents"][0]["site_id"], "A")
        self.assertEqual(after["change"]["filled_gaps"], 1)
        self.assertEqual(after["change"]["replaced_readings"], 1)
        self.assertEqual(after["change"]["cells_reprocessed"], 2)
        self.assertEqual(after["change"]["feed_rows_reread"], 0)


if __name__ == "__main__":
    unittest.main()
