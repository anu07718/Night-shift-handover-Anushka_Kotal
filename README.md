RECEIPT: DGP1.eyJ2IjoxLCJyIjoiMjMxMDU1IiwibiI6IkFudXNoa2EgS290YWwiLCJzIjoxNzk3MjI2ODc0MjA4LCJhIjp7ImExIjoiMjcyNjA1IiwiYTIiOiI2NjE1MC40MiIsImEzIjoiMTQiLCJhNCI6IjQyLjE1IiwiYTUiOiJNSDEyMzUtMSwgTUgyMzEzLTMsIE1INjI5Mi0yLCBNSDc3NTQtMiwgTUg4NzIyLTIiLCJhNiI6IjY2MTUxLjMwIiwiYTciOiIxMCJ9LCJ0Ijp7ImExIjpbNDIwNjcyNiw0MjA2NzI2XSwiYTIiOls0MjE2NTI3LDQyMTY1MjddLCJhMyI6WzQyMjQzNzAsNDIyNDM3MF0sImE0IjpbNDIzMTc1Niw0MjMxNzU2XSwiYTUiOls0MjQwMzAxLDQyNDAzMDFdLCJhNyI6WzUxODM5NzIsNTE4Mzk3Ml0sImE2IjpbNTE5NTU5OSw1MTk1NTk5XX0sImNyIjo0NDEwNTM3LCJnIjo1Mjg1ODE4fQ.em3xf1

# 🌙 Night Desk: night shift handover

> **Someone forgot to leave the handover note—so Night Desk writes it.**
> A zero-dependency streaming telecom pipeline and Day/Night operations console that turns 278,059 noisy 5-minute reports across 480 cells into site outages, sleeping-cell evidence, ~0.1s checkpointed change diffs, interactive morning triage, and a full printable PDF report.

- **Live console:** https://night-shift-handover.onrender.com *(Render free tier: first visit after idle takes ~1 min to wake)*
- **Plain-language report:** [`docs/REPORT.md`](docs/REPORT.md) · [`docs/Project_Report.pdf`](docs/Project_Report.pdf)
- **Full data & charts PDF:** [`docs/Full_Report.pdf`](docs/Full_Report.pdf) *(every reading, KPI, timeline, traffic graph, sleeping-cell chart, 480-cell map, and handover note)*

![Night Desk overview](docs/img/overview.png)

---

## Contents

1. [Answers](#answers)
2. [How to run](#how-to-run)
3. [Rows per second (1 and 4 workers)](#rows-per-second)
4. [What was wrong in the data dictionary](#what-was-wrong-in-the-data-dictionary)
5. [How it works](#how-it-works)
6. [Sleeping cells: the method](#sleeping-cells-the-method)
7. [The console](#the-console)
8. [What makes it different](#what-makes-it-different)
9. [Change request](#change-request)
10. [HTTP API](#http-api)
11. [What I cut](#what-i-cut)
12. [Assumptions](#assumptions)
13. [End-to-end workflow](#end-to-end-workflow)
14. [Algorithms used](#algorithms-used)
15. [Tech stack](#tech-stack)
16. [Project layout](#project-layout)

---

## Answers

| | Question | Answer |
|---|---|---|
| A1 | Clean readings after R1 | **272605** |
| A2 | Total traffic, GB (R3) | **66150.42** |
| A3 | Unplanned incidents (R4–R6) | **14** |
| A4 | Mean PRB, % (R7) | **42.15** |
| A5 | Sleeping cells | **MH1235-1, MH2313-3, MH6292-2, MH7754-2, MH8722-2** |
| A6 | Total traffic after the change, GB | **66151.30** |
| A7 | Unplanned incidents after the change | **10** |

A6 and A7 come from the [change request](#change-request): 108 late rows, and an incident now needs 3 down intervals in a row. They were applied from a checkpoint, without re-reading the feed.

Three independent checks give the same answers:

- The pipeline itself, with 1, 2, 3, 4 or 8 workers.
- A separate batch recomputation in pandas (`tools/crosscheck.py`, A1–A4).
- The live replay in the console, which ticks ✓ for each answer when it finishes.
- For A6 and A7, `tools/verify_change.py` re-runs the full pipeline over a merged feed. Every output matches the incremental result: answers, incidents, cells and scorecard.

## How to run

You need Python 3.10 or newer and nothing else: no packages to install.

```bash
python -m nightshift.pipeline
```

```bash
python -m nightshift.change
```

```bash
python serve.py
```

- The first command reads the feed, prints A1–A5, and writes `out/` and `console/data.js`, plus a checkpoint in `out/state/`.
- The second applies the change request from that checkpoint and prints A6 and A7. It reads only `data/kpi_late.csv`.
- The third starts the console with live replay and the rule lab: open http://localhost:8000. Use the **Original / After change** switch at the top to see the night either way.

You can also open `console/index.html` straight from disk. Everything works except live replay and the rule lab, which need the server. There is no login screen.

| Command | What it does |
|---|---|
| `python -m unittest -v` | Rule tests (R1–R7, and the change request vs a full run) on small synthetic feeds |
| `python tools/crosscheck.py` | Recomputes A1–A4 with pandas and compares them with the pipeline (needs `pip install pandas`) |
| `python tools/verify_change.py` | Checks the incremental change request against a full re-run over a merged feed |
| `python tools/bench.py` | Measures rows/second with 1, 2 and 4 workers and writes `out/bench.json` |
| `python tools/export_pdf.py` | Exports the full console report (all readings, charts, graphs, map, scorecard) to `docs/Full_Report.pdf` |
| `python -m nightshift.pipeline --workers 1` | Runs with a different number of workers |
| `python -m nightshift.pipeline --set incident_min_intervals=3` | Changes any rule for one run (see [Change request](#change-request)) |
| `python -m nightshift.pipeline --rate 5000` | Throttles the feed to 5,000 rows/second, like a real live feed |

## Rows per second

From `python tools/bench.py`: the median of 5 runs over all 278,059 rows, measured end to end (first line read until the last worker returns). Measured on a 4-CPU Linux container with Python 3.13.

| Workers | Rows / second | Speed-up |
|---|---|---|
| **1** | **227,006** | 1.00× |
| 2 | 387,005 | 1.70× |
| **4** | **576,929** | **2.54×** |

The speed-up is less than 4× because one reader has to read every line in order. The reader only peeks at `ts` and `cell_id` and passes the raw line on; the workers do the full parse and all the rule work.

This was a measured fix. My first version parsed every row in the reader, and 4 workers were no faster than 1 (about 300k rows/second either way). Moving the parse into the workers is what made more workers pay off.

## What was wrong in the data dictionary

> *"prb_util: PRB utilisation. ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1."*

The data says otherwise:

| vendor | prb_util mean | max |
|---|---|---|
| ALPHA | 42.09 | 99.5 |
| BRAVO | 42.26 | 99.5 |
| **CHARLIE** | **0.42** | **0.9884** |

**CHARLIE** sends the 0–1 ratio, and BRAVO sends a percentage. The data wins, so CHARLIE values are multiplied by 100 (`prb_scale_by_vendor` in `config.json`).

- Following the dictionary literally (BRAVO × 100) gives a mean PRB of 1361%, which is impossible.
- Applying no scaling at all gives 33.75%.

I checked every other line of the dictionary against the data, and they all hold:

- `ingest_seq` increases down the file.
- `ts` values are on 5-minute UTC boundaries.
- `avail_sec` stays within 0–300.
- Decommissioned cells go silent exactly at `decommissioned_at`.
- No row is more than 2 hours late (the worst is 115 minutes).

## How it works

```mermaid
flowchart LR
    F[kpi_5min.csv<br/>278,059 rows] -->|one line at a time| R[Reader<br/>keeps the watermark]
    R -->|crc32 of cell_id| W1[Worker 1]
    R --> W2[Worker 2]
    R --> W3[Worker 3]
    R --> W4[Worker 4]
    W1 & W2 & W3 & W4 -->|per-cell results| K[Coordinator<br/>site merge R5, planned R6]
    K --> O[out/answers.json<br/>out/results.json]
    K --> J[console/data.js]
    J --> UI[Console]
    S[serve.py] -->|live replay, rule lab, API| UI
```

| Step | Rule | What happens |
|---|---|---|
| Stream | — | The reader reads one line at a time and never loads the whole file. Each line goes, unparsed, to one of N worker processes chosen by `crc32(cell_id)`, so everything about a cell lives in exactly one worker. |
| Watermark | R2 | The reader tracks the newest interval it has seen. Rows are at most 2 hours late, so a worker treats an interval as **final** once the watermark is more than 24 intervals past it. Until then the reading waits in a small buffer for its cell. |
| De-duplicate | R1 | While a reading is buffered, a second row for the same (cell, interval) replaces it only if its `ingest_seq` is higher. 5,454 duplicates; 2,181 of them carry a different byte counter. |
| Traffic | R3 | Final readings are processed in time order: volume = this counter − the previous one. If the counter went down, the cell restarted (74 times) and the volume is the reading itself. A cell's first reading counts as 0. |
| Down runs | R4, R5 | A cell is down only when `avail_sec = 0`. Two or more down intervals next to each other make a cell incident (40 in total). A missing row breaks the run. |
| Site merge | R5 | The coordinator merges cell incidents on the same site that overlap in time: 40 become 21 site incidents. |
| Planned | R6 | Maintenance windows are converted from IST (UTC+05:30) to UTC. A site incident fully inside its site's window is planned (7); the rest are unplanned (**14**). |
| PRB | R7 | Values are scaled per vendor, and the 1,391 empty values are left out of the average. |

## Sleeping cells: the method

A sleeping cell says it is on but serves nobody when it is normally busy. The check is **causal**: it only uses data already seen, so it runs on the live feed.

1. **Candidate reading:** `avail_sec = 300` **and** `rrc_conn = 0` **and** traffic volume = 0.
2. Consecutive candidate readings form a **silent run**. A missing row does not end the run; a reading with users or bytes does.
3. **Baseline:** the same cell at the same time of day **yesterday** (interval − 288).
4. A run is a **suspect** if all of these hold:
   - it lasts at least 12 readings (1 hour);
   - yesterday's baseline exists for at least 80% of its slots;
   - the cell carried traffic in at least 80% of those slots yesterday.

The last condition removes the decoys: many cells are silent for about 6 hours every night, at the same time on both days.

| cell | silent (UTC, 8 Dec) | readings | traffic missing vs yesterday |
|---|---|---|---|
| MH1235-1 | 05:20–08:45 | 41 | 12.23 GB |
| MH2313-3 | 07:40–11:20 | 44 | 11.75 GB |
| MH8722-2 | 08:05–12:40 | 55 | 48.61 GB |
| MH6292-2 | 09:10–13:15 | 47 | 34.14 GB |
| MH7754-2 | 10:25–13:25 | 36 | 17.49 GB |

The five are far apart from everything else. Even with the thresholds loosened to 2 readings and 30%, no other cell has a run longer than 16 readings. The shortest real run is 36 readings.

<img src="docs/img/sleeping-card.png" width="520" alt="Evidence card for a sleeping cell">

## The console

| | |
|---|---|
| **Situation report & quick actions**: the night in one sentence, animated A1–A5 tiles (click any tile to jump to its section), clickable sleeping-cell chips, and one-click **Full Report PDF**. | **The night at a glance**: every site with an event on one 48-hour line, live hover crosshair, outages, sleeping cells, maintenance windows, decommissionings, and IST night shading. |
| **Command palette (`/` or `Ctrl+K`)**: spotlight search across all 480 cells, sites, incidents, sleeping cells, vendor/cluster scopes, and console actions with `↑`/`↓`/`Enter`. | **Scorecard cross-filtering**: availability, down time, unplanned outages, traffic, drop-call rate and PRB per vendor/cluster. **Click any row** to scope Timeline, Incidents, Sleeping cells, and Map to that vendor or cluster. |
| **Incidents**: filter by unplanned/planned/all, live text search, sortable columns (`Site`, `Start`, `Duration`, `Cells down`), triage badges, and CSV export. | **Detail drawer**: click any incident, cell, timeline mark or map row. Inspect the site's 3 cells side by side, hoverable 48-h status strips, traffic sparkline, and inline handover triage status/notes. |
| **Sleeping-cell evidence**: area-shaded today vs. dashed yesterday chart with silent stretch highlighted, missing GB, and live triage status badge. | **Cell map**: 480 cells × 576 intervals with status and 10-step traffic views, maintenance windows, sorting, vendor/cluster filters, search, and clear-highlight control. |
| **Traffic slicer & cells down**: drag-select across the 48-h area graph (or pick *Full 48 h*, *Day 1*, *Day 2*, *Night 1/2 IST*) for live slice GB, peak, avg, max cells down, and incident count. | **Live replay**: streams the real pipeline from the server with SSE. A pulsing indicator, feed clock, and progress bar advance as incidents and sleepers confirm in real time. |
| **Rule lab & presets**: one-click preset chips (*3-slot incident*, *Binary GiB*, *Ignore missing gaps*, *Strict 2h sleeper*) or custom overrides on `serve.py`. | **Interactive handover triage & note**: clickable checklist (`Open` → `Investigating` → `Ticket raised` → `Resolved`) + inline notes persisted in `localStorage` and synced with the Detail Drawer. Export live `[x]` Markdown, **Copy Slack brief**, print, or save **Full Report PDF**. |
| **Day & Night Desk themes (`T`)**: glassmorphic dark Night Desk and clean editorial light Day Desk, synced to system preference, plus **UTC ↔ IST** (`U`), mobile section pills, and shortcuts (`?`). | |

<img src="docs/img/overview-light.png" alt="Light theme (day desk)">

<img src="docs/img/timeline.png" alt="The night at a glance">

<img src="docs/img/drawer.png" alt="Detail drawer for a sleeping cell">

## What makes it different

- **It closes the loop from detection to morning triage.** "Nobody left a handover note", so Night Desk generates an interactive triage checklist (synced with the Detail Drawer and persisted in `localStorage`) with one-click **Markdown**, **Slack brief**, and **Full Report PDF** exports.
- **It really is live.** The same streaming pipeline can be replayed against the feed in the browser. You watch incidents get confirmed two hours of feed time after they start, exactly as R2 forces in real life.
- **The change request is applied incrementally.** Late rows and a new rule are applied from a checkpoint in about 0.1 s: 0 feed rows re-read, 36 of 480 cells re-processed. A full re-run proves the result is identical.
- **Every rule is a dial, not a rewrite.** You can change any rule from the CLI (`--set`), from the Rule Lab presets, or through `GET /api/whatif`, and see the effect on the answers in under a second.
- **Cross-filtered evidence, not just lists.** Click a vendor or cluster in the Scorecard to scope the entire console, drag-slice the traffic curve, inspect today-vs-yesterday sleeping-cell charts, or jump anywhere with `Ctrl+K` / `/`.
- **Checked four ways.** The streaming result (for any worker count), a pandas batch recomputation, live replay, and `tools/verify_change.py` (merged-feed full re-run) all match.
- **Zero dependencies.** The pipeline and server use only the Python standard library, and the console is one HTML file.

<img src="docs/img/rule-lab.png" alt="Rule lab">

## Change request

The change request had two parts:

1. **Late rows.** A collector was offline and has now sent what it held: `kpi_late.csv`, 108 rows, all more than 2 hours late. Some fill gaps and some replace readings; R1 still applies.
2. **New rule.** An incident now needs **3** down intervals in a row, not 2.

It also said: try not to re-read the whole feed.

```bash
python -m nightshift.change
```

| | Before | After |
|---|---|---|
| Total traffic, GB | 66150.42 (A2) | **66151.30 (A6)** |
| Unplanned incidents | 14 (A3) | **10 (A7)** |
| Clean readings | 272605 | 272683 |
| Mean PRB, % | 42.15 | 42.14 |
| Sleeping cells | 5 | the same 5 |

**What the late rows contained:**

- Every late row has a higher `ingest_seq` than anything in the feed, so under R1 each one wins.
- **78 rows fill gaps:**
  - MH4189-1/2/3 on 7 Dec, 18:00–18:45.
  - MH5190-1/2/3 on 8 Dec, 08:00–09:15. During that time all three cells go down (08:15–09:05) and then restart their byte counters.
- **30 rows replace** the final 23:55 reading of 30 cells, each with a higher byte counter.

**Why A7 is 10:**

- The new 3-interval rule drops 5 two-interval outages: MH3168, MH3602, MH1057, MH8136 and MH9928. That gives 14 → 9.
- The late rows add **MH5190**: a 50-minute outage of all three cells, with no maintenance window. That gives 9 → 10.

**How it avoids re-reading the feed:**

- **The checkpoint.** The normal run saves one checkpoint file per worker, holding each of its cells' clean readings, plus an index of where each cell starts. It also keeps every down run of any length, not only the ones long enough to be incidents.
- **Only the late file is read.** `nightshift/change.py` streams `kpi_late.csv` and nothing else.
- **Only the touched cells are re-processed.** It seeks straight to the 36 cells the late rows touch, merges the late rows in with R1, and re-runs those cells through the same `Worker` code as the live pipeline.
- **The new rule is a filter.** The 3-interval rule is applied to the kept down runs of all 480 cells, so the other 444 cells are not re-processed at all.
- **The same assembly code.** Incidents, answers and console data are rebuilt with the same code as the normal run. The results go to `out/answers_after.json`, `out/results_after.json` and `console/data_after.js`, next to the originals.
- **Fast.** It takes about 0.1 s, reads 0 feed rows and re-processes 36 of 480 cells.

If a future change alters a rule that is decided per reading, for example what counts as down, the PRB scaling or the sleeping-cell thresholds, every cell is re-processed from the checkpoint. The feed is still not read again.

**Checked:**

- `python tools/verify_change.py` builds a merged feed (original plus late rows, in time order) and runs the whole streaming pipeline over it with the new rule. Answers, quality counts, incidents, sleeping cells, the network series, all 480 cell rows and the scorecard are **identical** to the incremental result.
- A unit test does the same on a small feed.
- An independent pandas run gives the same A6 and A7.
- The change step gives the same result whether the checkpoint was written by 1, 3, 4 or 8 workers.

<img src="docs/img/change-request.png" alt="Change request section">

**In the console:**

- The **Change request** section shows A6 and A7, what was applied, and the incidents that were added or dropped, with the reason for each.
- The **Original / After change** switch (or the `C` key) re-renders the whole console for the changed night.
- The handover note gains a change-request section.
- `GET /api/change` returns the same summary.

### Other rule changes

Every rule is a setting in [`config.json`](config.json). Any rule can be changed for one full run without editing code, or the same way through the change step:

```bash
python -m nightshift.pipeline --set incident_min_intervals=3
```

```bash
python -m nightshift.change --late data/kpi_late.csv --set incident_min_intervals=3
```

The console's **Rule lab** does the same, as does `GET /api/whatif?incident_min_intervals=3`.

| key | rule | default |
|---|---|---|
| `max_lateness_minutes` | R2 late-row limit | 120 |
| `bytes_per_gb` | R3 GB size | 1000000000 |
| `down_avail_sec` | R4: down when `avail_sec` ≤ this | 0 |
| `incident_min_intervals` | R5 run length | 2 (3 after the change request) |
| `missing_row_breaks_down_run` | R5: whether a missing row breaks a run | true |
| `merge_touching_incidents` | R5: also merge back-to-back incidents | false |
| `maintenance_tz_offset_minutes` | R6 window time zone | 330 (IST) |
| `prb_scale_by_vendor` | R7 vendor scaling | CHARLIE × 100 |
| `sleep_min_intervals`, `sleep_min_baseline_busy_fraction` | sleeping-cell thresholds | 12, 0.8 |

## HTTP API

`serve.py` serves the console and also exposes the following endpoints:

| Endpoint | Returns |
|---|---|
| `GET /health` | `{"ok": true}` |
| `GET /api/answers` | A1–A5, the data-quality counts, and A6/A7 once the change request is applied |
| `GET /api/change` | The change request: A6, A7, the late rows, and the incidents added or dropped |
| `GET /api/incidents?planned=false` | Site incidents |
| `GET /api/sleeping` | Sleeping-cell suspects with their evidence series |
| `GET /api/scorecard` | Results by vendor and by cluster |
| `GET /api/cells/MH8722-2` | One cell: stats, its 48 h status string, its incidents |
| `GET /api/whatif?incident_min_intervals=3` | The answers re-computed with changed rules, next to the baseline |
| `GET /api/live?speed=24&workers=4` | Server-Sent Events: progress, incidents and sleeping cells as they are confirmed, then the answers |

## What I cut

- **Sleeping cells on day 1.** The method compares with yesterday, and day 1 has none. The brief plants them on day 2.
- **Crash recovery during the stream.** The checkpoint is written at the end of a run, not continuously. A crash mid-stream means replaying the feed. There is no database.
- **Stacking change requests.** The change step always starts from the original run's checkpoint and does not overwrite it. A second change request would be applied together with the first in one call, not on top of it.
- **A live map.** Live replay streams counters and events; the map shows the finished run.
- **Exact per-reading traffic on the map.** The traffic view uses 10 levels to keep the page small. Exact numbers are in `out/results.json` and the API.
- **More than one heavy run at a time on the server.** Replays and rule-lab runs take turns, so a small free instance is not overloaded.
- **Authentication.** The brief asks for no login screen.

## Assumptions

- "2 or more down intervals in a row" means intervals next to each other in time, and a missing row breaks the run (R4). This does not change any answer here: no two down readings are separated by a gap.
- An incident covers [first down interval, last down interval + 5 min). Incidents are merged only if they share time; touching is not enough. Merging touching ones too would also give 21 here.
- "Fully inside" means window start ≤ incident start and incident end ≤ window end, after converting IST to UTC.
- The late rows are accepted even though they break R2's 2-hour limit, because the change request says to apply them. In the live stream, a row that late would still be counted as `rows_later_than_allowed`.

## End-to-end workflow

```mermaid
flowchart TD
    A[Render build / local run] --> B[python -m nightshift.pipeline]
    B --> C{Stream kpi_5min.csv<br/>row by row}
    C --> D[Route by crc32 cell_id<br/>to N workers]
    D --> E[Buffer until watermark<br/>passes interval + 2 h]
    E --> F[R1 dedup → R3 traffic → R4 down runs<br/>R7 PRB → sleeping-cell detector]
    F --> G[Coordinator: site merge R5,<br/>planned vs unplanned R6]
    G --> H[(out/answers.json · results.json<br/>out/state checkpoint)]
    H --> I[python -m nightshift.change<br/>late rows + new rules]
    I --> J[(answers_after.json · data_after.js)]
    H & J --> K[serve.py: console, JSON API, SSE live replay]
    K --> L[Night-shift engineer:<br/>triage checklist, handover note, PDF]
```

## Algorithms used

There is no trained ML model in this project on purpose: every decision is a deterministic, explainable rule that an on-call engineer can check by hand.

| Problem | Algorithm | Where |
|---|---|---|
| Parallelism without locks | **Hash partitioning**: `crc32(cell_id) mod N` sends every row for a cell to the same worker process | `nightshift/pipeline.py` |
| Late and out-of-order rows | **Event-time watermark with bounded lateness** (24 intervals = 2 h) before an interval is final | `nightshift/worker.py` |
| Duplicate rows | **Last-writer-wins** de-duplication on the highest `ingest_seq` | `worker.py` |
| Traffic from cumulative counters | **Counter delta with reset detection** (a falling counter means the cell restarted) | `worker.py` |
| Outages | **Run-length detection** of consecutive `avail_sec = 0` intervals (≥ 2) | `worker.py` |
| Site incidents | **Sort-and-sweep interval merge** of overlapping cell incidents per site | `pipeline.py` |
| Planned vs unplanned | **Interval containment** test after IST → UTC conversion | `pipeline.py` |
| Sleeping cells | **Causal anomaly detection** against a **seasonal (lag-288, same time yesterday) baseline**, with run-length and coverage thresholds | `worker.py` |
| PRB utilisation | Per-vendor scaling + **NaN-skipping mean** | `worker.py` |
| Change requests in ~0.1 s | **Incremental recompute** from an indexed checkpoint (seek to a cell's pickle offset); the incident rule becomes a filter over stored runs | `nightshift/change.py` |

## Tech stack

| Layer | Technology | Notes |
|---|---|---|
| **Streaming pipeline & change engine** | Python 3.10+ (stdlib only) | `multiprocessing`, `zlib.crc32` routing, `pickle` per-worker checkpoints (`nightshift/`) |
| **Web server & live stream** | Python `ThreadingHTTPServer` + SSE | Standard-library HTTP server, JSON endpoints, and Server-Sent Events (`serve.py`) |
| **Operations console** | Single-file HTML5, CSS3, Vanilla JS | Day/Night CSS variables, Canvas (480-cell map & drawer strips), SVG (charts & timeline), `localStorage` triage state (`console/index.html`) |
| **PDF export** | CSS `@media print` + headless Chrome/Edge | In-browser **Full Report PDF** button & `tools/export_pdf.py` |
| **Testing & verification** | `unittest`, `pandas` *(optional)* | Rule & checkpoint tests (`tests/test_rules.py`), independent batch check (`tools/crosscheck.py`), throughput bench (`tools/bench.py`) |
| **Deployment** | Render (`render.yaml`) | Free Python 3.12.7 web service with `/health` check |

## Project layout

```
nightshift/pipeline.py   reader, routing, coordinator, site incidents, scorecard, outputs, CLI
nightshift/worker.py     per-cell streaming state: parse, R1-R7, sleeping-cell runs, live events, checkpoint
nightshift/change.py     the change request: late rows + new rules, applied from the checkpoint
change_request.json      what the change request asks for (late-rows file + rule overrides)
serve.py                 console server: live replay (SSE), rule lab, JSON API, /health
console/index.html       the console: one file, vanilla JS, canvas + SVG (data.js is generated)
config.json              every rule as a setting
data/                    the three input files, plus kpi_late.csv from the change request
out/                     answers.json, results.json, bench.json, *_after.json, state/ (checkpoint, not committed)
tests/test_rules.py      rule tests
tools/crosscheck.py      independent pandas check of A1-A4
tools/bench.py           throughput benchmark
tools/verify_change.py   incremental change request vs a full re-run
tools/export_pdf.py      exports the full console report (readings, charts, graphs) to PDF
docs/                    plain-language report (MD + PDF), Full_Report.pdf, and screenshots
render.yaml              Render deployment (free Python web service)
```
