"""Per-cell streaming state.  Each worker process owns a disjoint set of cells
(routed by hash of cell_id), so all per-cell state lives in exactly one place.

Readings are buffered until the global watermark says no more rows can arrive
for that interval (R2: a row is at most 2 hours late).  Only then is a reading
"final": it is de-duplicated (R1), turned into traffic (R3), checked for down
(R4/R5), averaged for PRB (R7), and fed to the sleeping-cell detector.
"""

import os
import pickle
from datetime import datetime

INTERVALS_PER_DAY = 288

# Grid codes, one char per cell per interval, used by the console map.
UP, PARTIAL, DOWN, QUIET, SLEEP = "U", "P", "D", "Q", "S"


class CellState:
    __slots__ = (
        "cell_id", "site_id", "scale", "pending", "last_iv", "last_ctr",
        "down_start", "down_last", "down_len", "incidents",
        "grid", "vol", "rrc", "prb", "sleep_run", "sleeps", "restarts",
        "n", "avail_sum", "down_n", "drops", "attempts", "prb_sum", "prb_n",
        "runs", "readings",
    )

    def __init__(self, cell_id, site_id, scale):
        self.cell_id = cell_id
        self.site_id = site_id
        self.scale = scale
        self.pending = {}          # interval -> (seq, row)   (not yet final)
        self.last_iv = None        # last finalised interval
        self.last_ctr = None       # its dl_bytes_total
        self.down_start = None
        self.down_last = None
        self.down_len = 0
        self.incidents = []        # (start_iv, end_iv_exclusive, n_intervals)
        self.runs = []             # every down run, any length: the R5 threshold is then a filter
        self.readings = []         # final clean readings, kept for the checkpoint
        self.grid = {}             # interval -> code
        self.vol = {}              # interval -> bytes (R3)
        self.rrc = {}              # interval -> rrc_conn
        self.prb = {}              # interval -> normalised PRB % (or None)
        self.sleep_run = None
        self.sleeps = []
        self.restarts = 0
        self.n = self.avail_sum = self.down_n = self.drops = self.attempts = self.prb_n = 0
        self.prb_sum = 0.0


class Worker:
    def __init__(self, cells, cfg, ix=None, events=None):
        self.cfg = cfg
        self.ix = ix                # column positions in a raw CSV line
        self.events = events        # optional queue for live events
        self.step = cfg["interval_minutes"] * 60
        self.ts_cache = {}
        self.cells = {}
        for cid, (site, vendor) in cells.items():
            scale = cfg["prb_scale_by_vendor"].get(vendor, 1)
            self.cells[cid] = CellState(cid, site, scale)
        self.lateness = cfg["max_lateness_minutes"] // cfg["interval_minutes"]
        self.stats = dict(rows=0, duplicates=0, clean=0, too_late=0, unknown_cell=0, malformed=0,
                          prb_sum=0.0, prb_n=0, prb_empty=0, bytes=0)
        self.net_bytes = {}        # interval -> bytes over all my cells
        self.watermark = None

    # ---------------------------------------------------------------- ingest
    def parse(self, line):
        """Raw CSV line -> (seq, iv, cell_id, dl, prb, rrc, drops, attempts, avail).
        Parsing happens here, in the worker, so it runs in parallel."""
        f = line.rstrip("\r\n").split(",")
        ix = self.ix
        ts = f[ix[1]]
        iv = self.ts_cache.get(ts)
        if iv is None:
            iv = self.ts_cache[ts] = interval_of(ts, self.step)
        prb = f[ix[4]]
        return (int(f[ix[0]]), iv, f[ix[2]], int(f[ix[3]]),
                float(prb) if prb != "" else None,
                int(f[ix[5]]), int(f[ix[6]]), int(f[ix[7]]), int(f[ix[8]]))

    def ingest(self, lines, watermark):
        """lines: raw CSV lines (or already-parsed tuples)."""
        st = self.stats
        for line in lines:
            st["rows"] += 1
            if isinstance(line, str):
                try:
                    r = self.parse(line)
                except (ValueError, IndexError):
                    st["malformed"] += 1
                    continue
            else:
                r = line
            c = self.cells.get(r[2])
            if c is None:
                st["unknown_cell"] += 1
                continue
            iv = r[1]
            if c.last_iv is not None and iv <= c.last_iv:
                # R2 says this cannot happen; count it so we would notice.
                st["too_late"] += 1
                continue
            old = c.pending.get(iv)
            if old is not None:
                st["duplicates"] += 1
                if old[0] > r[0]:          # R1: highest ingest_seq wins
                    continue
            c.pending[iv] = (r[0], r)
        if watermark is not None and (self.watermark is None or watermark > self.watermark):
            self.watermark = watermark
            self.finalise(watermark - self.lateness - 1)

    def finalise(self, upto):
        for c in self.cells.values():
            if not c.pending:
                continue
            ready = [iv for iv in c.pending if upto is None or iv <= upto]
            if not ready:
                continue
            ready.sort()
            for iv in ready:
                self._process(c, c.pending.pop(iv)[1])

    # ------------------------------------------------------------- per reading
    def _process(self, c, r):
        cfg, st = self.cfg, self.stats
        _, iv, _, ctr, prb, rrc, drops, att, avail = r
        c.readings.append(r)
        st["clean"] += 1
        c.n += 1
        c.avail_sum += avail
        c.drops += drops
        c.attempts += att

        # R3 traffic from a running counter
        if c.last_ctr is None:
            vol = 0
        elif ctr < c.last_ctr:
            vol = ctr
            c.restarts += 1
        else:
            vol = ctr - c.last_ctr
        prev_iv = c.last_iv
        c.last_iv, c.last_ctr = iv, ctr
        c.vol[iv] = vol
        c.rrc[iv] = rrc
        st["bytes"] += vol
        self.net_bytes[iv] = self.net_bytes.get(iv, 0) + vol

        # R7 PRB, normalised to percent, empties left out
        if prb is None:
            st["prb_empty"] += 1
            c.prb[iv] = None
        else:
            p = prb * c.scale
            st["prb_sum"] += p
            st["prb_n"] += 1
            c.prb_sum += p
            c.prb_n += 1
            c.prb[iv] = p

        # R4 / R5 down runs
        down = avail <= cfg["down_avail_sec"]
        if down:
            c.down_n += 1
        contiguous = prev_iv is not None and iv == prev_iv + 1
        if down:
            if c.down_len and (contiguous or not cfg["missing_row_breaks_down_run"]):
                c.down_len += 1
            else:
                self._close_down(c)
                c.down_start, c.down_len = iv, 1
            c.down_last = iv
        else:
            self._close_down(c)

        # grid code
        if down:
            code = DOWN
        elif avail < cfg["sleep_full_avail_sec"]:
            code = PARTIAL
        elif vol == 0:
            code = QUIET
        else:
            code = UP
        c.grid[iv] = code

        # sleeping cell: fully available, no users, no bytes - when yesterday
        # at the same time of day this cell carried traffic.
        asleep = (avail >= cfg["sleep_full_avail_sec"] and vol == 0 and rrc == 0
                  and prev_iv is not None)
        if asleep:
            run = c.sleep_run
            if run is None:
                run = c.sleep_run = dict(start=iv, end=iv, n=0, known=0, busy=0, expected=0)
            run["end"] = iv
            run["n"] += 1
            y = c.vol.get(iv - INTERVALS_PER_DAY)
            if y is not None:
                run["known"] += 1
                if y > 0:
                    run["busy"] += 1
                    run["expected"] += y
        else:
            self._close_sleep(c)

    def _close_down(self, c):
        if c.down_len:
            c.runs.append((c.down_start, c.down_last + 1, c.down_len))
        if c.down_len >= self.cfg["incident_min_intervals"]:
            c.incidents.append((c.down_start, c.down_last + 1, c.down_len))
            if self.events is not None:
                self.events.put(("incident", c.cell_id, c.site_id, c.down_start, c.down_last + 1, c.down_len))
        c.down_start, c.down_len = None, 0

    def _close_sleep(self, c):
        run, c.sleep_run = c.sleep_run, None
        if run is None:
            return
        cfg = self.cfg
        # Yesterday's reading can be missing for a few slots; judge on the ones
        # we have, but require most of the run to have a baseline at all.
        frac = cfg["sleep_min_baseline_busy_fraction"]
        if (run["n"] >= cfg["sleep_min_intervals"] and run["known"] >= frac * run["n"]
                and run["busy"] >= frac * run["known"]):
            c.sleeps.append(run)
            if self.events is not None:
                self.events.put(("sleep", c.cell_id, c.site_id, run["start"], run["end"] + 1, run["n"], run["expected"]))

    # ------------------------------------------------------------------ finish
    def finish(self, state_path=None):
        """Flush everything and return per-cell results.  With state_path, also
        write this worker's checkpoint: every cell's clean readings, pickled one
        cell at a time so a later change can load just the cells it touches."""
        self.finalise(None)
        index = {}
        if state_path:
            with open(state_path, "wb") as f:
                for c in self.cells.values():
                    off = f.tell()
                    pickle.dump(c.readings, f, protocol=pickle.HIGHEST_PROTOCOL)
                    index[c.cell_id] = (os.path.basename(state_path), off, f.tell() - off)
        out = []
        for c in self.cells.values():
            self._close_down(c)
            self._close_sleep(c)
            for run in c.sleeps:
                for iv in range(run["start"], run["end"] + 1):
                    if c.grid.get(iv) == QUIET:
                        c.grid[iv] = SLEEP
            out.append(dict(
                cell_id=c.cell_id, site_id=c.site_id, restarts=c.restarts,
                n=c.n, avail_sum=c.avail_sum, down_n=c.down_n, drops=c.drops, attempts=c.attempts,
                prb_sum=c.prb_sum, prb_n=c.prb_n,
                incidents=c.incidents, runs=c.runs, sleeps=c.sleeps,
                grid=c.grid, vol=c.vol, rrc=c.rrc, prb=c.prb,
            ))
        return dict(stats=self.stats, net_bytes=self.net_bytes, cells=out, index=index)


def interval_of(ts, step):
    """'2026-12-07T00:05:00Z' -> integer interval number since the epoch."""
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return int(dt.timestamp()) // step


def run_worker(cells, cfg, ix, inq, outq, events=None, state_path=None):
    """Process entry point: consume batches until a None sentinel."""
    w = Worker(cells, cfg, ix, events)
    while True:
        msg = inq.get()
        if msg is None:
            break
        rows, wm = msg
        w.ingest(rows, wm)
    outq.put(w.finish(state_path))
