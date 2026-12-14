RECEIPT: <paste the receipt from the assessment page here>

# 🌙 Night Desk: night shift handover

**A streaming pipeline and an operations console that tell the morning shift what happened to a 480-cell mobile network overnight: what broke, how much traffic flowed, and which cells look healthy but carry nothing.**

**Live console:** https://night-shift-handover.onrender.com
(Render free tier: the first visit after a quiet spell takes about a minute to wake up.)

**Plain-language report:** [`docs/REPORT.md`](docs/REPORT.md) · [PDF](docs/Project_Report.pdf)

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
13. [Project layout](#project-layout)

---

## Answers

| | Question | Answer |
|---|---|---|
| A1 | Clean readings after R1 | **272605** |
| A2 | Total traffic, GB (R3) | **66150.42** |
| A3 | Unplanned incidents (R4–R6) | **14** |
| A4 | Mean PRB, % (R7) | **42.15** |
| A5 | Sleeping cells | **MH1235-1, MH2313-3, MH6292-2, MH7754-2, MH8722-2** |
| A6 | Total traffic after the change, GB | *change request still locked* (see [Change request](#change-request)) |
| A7 | Unplanned incidents after the change | *change request still locked* |

Three independent checks give the same answers:

- The pipeline itself, with 1, 2, 3, 4 or 8 workers.
- A separate batch recomputation in pandas (`tools/crosscheck.py`, A1–A4).
- The live replay in the console, which ticks ✓ for each answer when it finishes.

## How to run

You need Python 3.10 or newer and nothing else: no packages to install.

```bash
python -m nightshift.pipeline
```

```bash
python serve.py
```

The first command reads the feed, prints the answers and writes `out/` and `console/data.js`. The second starts the console with live replay and the rule lab: open http://localhost:8000.

You can also open `console/index.html` straight from disk. Everything works except live replay and the rule lab, which need the server. There is no login screen.

| Command | What it does |
|---|---|
| `python -m unittest -v` | Rule tests (R1–R7) on small synthetic feeds |
| `python tools/crosscheck.py` | Recomputes A1–A4 with pandas and compares them with the pipeline (needs `pip install pandas`) |
| `python tools/bench.py` | Measures rows/second with 1, 2 and 4 workers and writes `out/bench.json` |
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
| **Situation report**: the night in one sentence, plus A1–A5 as tiles. Click a sleeping cell to open it. | **The night at a glance**: every site with an event on one 48-hour line. Outages, sleeping cells, maintenance windows, decommissionings and night-time shading in India. |
| **Incidents**: filter to unplanned, planned or all; each row shows each cell's own down span and any window it overlaps but escapes; export to CSV. | **Detail drawer**: click any incident, cell, timeline mark or map row. You get the site's three cells side by side around the outage, the cell's 48 h status and traffic, availability, drop-call rate and PRB. |
| **Sleeping-cell evidence**: a chart of today against yesterday with the silent stretch marked, the GB that went missing, and proof that availability was 300 s while users and bytes were 0. | **Cell map**: 480 cells × 576 intervals with status and traffic views, maintenance windows outlined, sorting (including least available first), vendor and cluster filters, and search. |
| **Traffic and cells down**: network GB per 5 minutes, and how many cells were down at each moment. | **Live replay**: streams the real pipeline from the server with Server-Sent Events. A feed clock and progress bar advance, and incidents and sleepers appear the moment the workers confirm them. |
| **Rule lab**: change a rule (R2–R7), and the server re-runs the pipeline and shows exactly which answers move. | **Scorecard**: availability, down time, unplanned outages, traffic, drop-call rate and PRB per vendor and per cluster, with the weakest values flagged. |
| **Handover note**: Markdown with checkboxes, sleepers first and outages from biggest to smallest. Copy, download or print it. | **Light and dark themes**: the dark "night desk" and a light "day desk" for the morning shift. It follows your system setting, switches with the sun/moon button or `T`, and remembers your choice. |
| **UTC ↔ IST** switch everywhere. | Keyboard shortcuts (`/` `U` `T` `R` `1–9` `Esc` `?`) and a phone-friendly layout. |

<img src="docs/img/overview-light.png" alt="Light theme (day desk)">

<img src="docs/img/timeline.png" alt="The night at a glance">

<img src="docs/img/drawer.png" alt="Detail drawer for a sleeping cell">

## What makes it different

- **It answers the brief's real question.** "Nobody left a handover note", so the console *writes one*: prioritised, with checkboxes, ready to paste.
- **It really is live.** The same streaming pipeline can be replayed against the feed in the browser. You watch incidents get confirmed two hours of feed time after they start, exactly as R2 forces in real life.
- **The change request is a dial, not a rewrite.** Every rule is a setting. You can change it from the CLI (`--set`), from the rule lab, or through `GET /api/whatif`, and see the effect on A1–A5 in under a second.
- **Evidence, not just a list.** Every sleeping cell comes with its own today-against-yesterday chart. Every outage shows the site's three cells side by side.
- **Checked three ways.** The streaming result, a pandas batch recomputation and the live replay all agree, for any number of workers.
- **Zero dependencies.** The pipeline and server use only the Python standard library, and the console is one HTML file.

<img src="docs/img/rule-lab.png" alt="Rule lab">

## Change request

The change request (A6 and A7) is still locked. Every rule that is likely to change is in [`config.json`](config.json) and can be overridden for one run, with no code edit:

```bash
python -m nightshift.pipeline --set incident_min_intervals=3
```

```bash
python -m nightshift.pipeline --set bytes_per_gb=1073741824
```

```bash
python -m nightshift.pipeline --set missing_row_breaks_down_run=false
```

You can do the same in the console's **Rule lab**, or with `GET /api/whatif?incident_min_intervals=3`.

| key | rule | default |
|---|---|---|
| `max_lateness_minutes` | R2 late-row limit | 120 |
| `bytes_per_gb` | R3 GB size | 1000000000 |
| `down_avail_sec` | R4: down when `avail_sec` ≤ this | 0 |
| `incident_min_intervals` | R5 run length | 2 |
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
| `GET /api/answers` | A1–A5 and the data-quality counts |
| `GET /api/incidents?planned=false` | Site incidents |
| `GET /api/sleeping` | Sleeping-cell suspects with their evidence series |
| `GET /api/scorecard` | Results by vendor and by cluster |
| `GET /api/cells/MH8722-2` | One cell: stats, its 48 h status string, its incidents |
| `GET /api/whatif?incident_min_intervals=3` | The answers re-computed with changed rules, next to the baseline |
| `GET /api/live?speed=24&workers=4` | Server-Sent Events: progress, incidents and sleeping cells as they are confirmed, then the answers |

## What I cut

- **Sleeping cells on day 1.** The method compares with yesterday, and day 1 has none. The brief plants them on day 2.
- **Persistence.** State lives in memory for one run. There is no database, and a crash means replaying the feed.
- **A live map.** Live replay streams counters and events; the map shows the finished run.
- **Exact per-reading traffic on the map.** The traffic view uses 10 levels to keep the page small. Exact numbers are in `out/results.json` and the API.
- **More than one heavy run at a time on the server.** Replays and rule-lab runs take turns, so a small free instance is not overloaded.
- **Authentication.** The brief asks for no login screen.

## Assumptions

- "2 or more down intervals in a row" means intervals next to each other in time, and a missing row breaks the run (R4). This does not change any answer here: no two down readings are separated by a gap.
- An incident covers [first down interval, last down interval + 5 min). Incidents are merged only if they share time; touching is not enough. Merging touching ones too would also give 21 here.
- "Fully inside" means window start ≤ incident start and incident end ≤ window end, after converting IST to UTC.

## Project layout

```
nightshift/pipeline.py   reader, routing, coordinator, site incidents, scorecard, outputs, CLI
nightshift/worker.py     per-cell streaming state: parse, R1-R7, sleeping-cell runs, live events
serve.py                 console server: live replay (SSE), rule lab, JSON API, /health
console/index.html       the console: one file, vanilla JS, canvas + SVG (data.js is generated)
config.json              every rule as a setting
data/                    the three input files
out/                     answers.json, results.json, bench.json
tests/test_rules.py      rule tests
tools/crosscheck.py      independent pandas check of A1-A4
tools/bench.py           throughput benchmark
docs/                    plain-language report (MD + PDF) and screenshots
render.yaml              Render deployment (free Python web service)
```
