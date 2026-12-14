RECEIPT: <paste the receipt from the assessment page here>

# Night shift handover

A streaming pipeline and a web console for the NOC handover task. The pipeline reads 48 hours of 5-minute cell counters (`kpi_5min.csv`) as a live feed, cleans them, and finds incidents and sleeping cells. The console shows the next shift what happened, can replay the night live, and writes the handover note for you.

- **Live console:** https://night-shift-handover.onrender.com (Render free tier: the first visit after a quiet spell takes about a minute to wake up)
- Python 3.10+, standard library only. pandas is used only by the optional cross-check script.

## How to run

```bash
python -m nightshift.pipeline
```

```bash
python serve.py
```

The first command runs the pipeline: it writes `out/answers.json` and `console/data.js` and prints the answers. The second serves the console on http://localhost:8000 and enables live replay. You can also open `console/index.html` straight from disk; everything works except live replay. There is no login screen.

| Command | What it does |
|---|---|
| `python -m unittest -v` | Rule tests (R1–R7) on small synthetic feeds |
| `python tools/crosscheck.py` | Recomputes A1–A4 in batch with pandas and compares them with the pipeline |
| `python tools/bench.py` | Measures rows/second with 1, 2 and 4 workers (writes `out/bench.json`) |
| `python -m nightshift.pipeline --workers 1` | Runs with a different number of workers |
| `python -m nightshift.pipeline --set incident_min_intervals=3` | Overrides any rule from `config.json` for one run |
| `python -m nightshift.pipeline --rate 5000` | Throttles the feed to 5,000 rows/second, like a live feed |

## Answers

| | Question | Answer |
|---|---|---|
| A1 | Clean readings after R1 | **272605** |
| A2 | Total traffic, GB (R3) | **66150.42** |
| A3 | Unplanned incidents (R4–R6) | **14** |
| A4 | Mean PRB, % (R7) | **42.15** |
| A5 | Sleeping cells | **MH1235-1, MH2313-3, MH6292-2, MH7754-2, MH8722-2** |
| A6 | Total traffic after the change, GB | *change request still locked* |
| A7 | Unplanned incidents after the change | *change request still locked* |

The answers are the same with 1, 2, 3, 4 and 8 workers. The pandas cross-check gives the same A1–A4, and so does the live replay.

## Rows per second

Run `python tools/bench.py`: the median of 5 runs over all 278,059 rows, end to end (first line read until the last worker returns its results), on a 4-CPU Linux container with Python 3.13.

| Workers | Rows / second | Speed-up |
|---|---|---|
| 1 | **250,232** | 1.00× |
| 2 | 416,532 | 1.66× |
| 4 | **558,964** | 2.23× |

The speed-up is less than 4× because one reader has to read every line in order. The reader only splits off `ts` and `cell_id` and passes the raw line on; the workers do the full parse and all the computation. My first version parsed every row in the reader, and 4 workers were barely faster than 1 (about 300k rows/second either way). Moving the parse into the workers is what made more workers pay off.

## What was wrong in the data dictionary

The dictionary says: *"PRB utilisation. ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1."*

The data disagrees:

| vendor | prb_util mean | max |
|---|---|---|
| ALPHA | 42.09 | 99.5 |
| BRAVO | 42.26 | 99.5 |
| **CHARLIE** | **0.42** | **0.9884** |

**CHARLIE** is the vendor that sends a 0–1 ratio. BRAVO sends a percentage. The data wins, so the pipeline multiplies CHARLIE's values by 100 (`prb_scale_by_vendor` in `config.json`).

- Following the dictionary literally (BRAVO × 100) gives a mean PRB of 1361%, which is impossible.
- Applying no scaling at all gives 33.75%.

I checked every other line of the dictionary against the data, and they hold:

- `ingest_seq` increases down the file.
- `ts` values are on 5-minute UTC boundaries.
- `avail_sec` stays within 0–300.
- Decommissioned cells stop reporting exactly at their `decommissioned_at` time.
- No row is more than 2 hours late (the worst is 115 minutes).

## How the pipeline works

```
kpi_5min.csv ─► reader ─► route by crc32(cell_id) ─► worker 1..N ─► coordinator ─► out/*.json, console/data.js
               one line at a time;              parse; per-cell state;   site merge (R5), planned (R6),
               keeps the watermark              R1, R3, R4, R7, sleep    totals, console data
```

- **The feed.** `nightshift/pipeline.py` reads the file one line at a time and never loads it whole. Each line goes, unparsed, to one of N worker processes (`nightshift/worker.py`), chosen by a hash of `cell_id`. All the state for a cell lives in exactly one worker. Lines travel in batches over `multiprocessing` queues.
- **Watermark (R2).** The reader tracks the newest interval it has seen and sends it along with each batch. Rows are at most 2 hours late, so a worker treats an interval as final once the watermark is more than 24 intervals past it. Until then the reading waits in a small buffer for its cell. A row that arrives after its interval has been finalised is counted; there were 0.
- **R1 duplicates.** While a reading is buffered, a second row for the same (cell, interval) replaces it if its `ingest_seq` is higher. There are 5,454 duplicates. 2,181 of them carry a different byte counter, so keeping the right one changes the traffic total.
- **R3 traffic.** Final readings are processed in time order for each cell. Volume is this counter minus the previous one. If the counter went down, the cell restarted (74 times) and the volume is the reading itself. A cell's first reading counts as 0. A missing row needs nothing special: the next difference covers the gap.
- **R4/R5 incidents.** A cell is down only when `avail_sec = 0`. Two or more down intervals next to each other make a cell incident, and a missing row breaks the run. The coordinator merges cell incidents on the same site that overlap in time: 40 cell incidents become 21 site incidents.
- **R6 planned.** A site incident is planned only if it lies fully inside an approved window for its site. Windows are converted from IST (UTC+05:30) to UTC first. 7 are planned and 14 are unplanned. 3 windows (CHG-99008, CHG-20539, CHG-18933) saw no outage, because "approved does not mean the work happened".
- **R7 PRB.** Values are scaled per vendor, and the 1,391 empty values are left out of the average.

## Sleeping cells: the method

A sleeping cell says it is on but serves nobody when it is normally busy. The check is causal, so it runs on the live feed:

1. **Candidate reading:** `avail_sec = 300`, `rrc_conn = 0` and traffic volume = 0.
2. Consecutive candidate readings form a **silent run**. A missing row does not end the run; a reading with users or bytes does.
3. **Baseline:** the same cell at the same time of day **yesterday** (interval − 288).
4. A run is a **suspect** if:
   - it lasts at least 12 readings (1 hour), and
   - yesterday's baseline exists for at least 80% of its slots, and
   - the cell carried traffic in at least 80% of those slots yesterday.

The last condition removes the decoys. Many cells are silent for about 6 hours every night, on both days at the same time, and "a cell that is quiet at the same time every day is not asleep".

| cell | silent (UTC, 8 Dec) | readings | traffic missing vs. yesterday |
|---|---|---|---|
| MH1235-1 | 05:20–08:45 | 41 | 12.23 GB |
| MH2313-3 | 07:40–11:20 | 44 | 11.75 GB |
| MH8722-2 | 08:05–12:40 | 55 | 48.61 GB |
| MH6292-2 | 09:10–13:15 | 47 | 34.14 GB |
| MH7754-2 | 10:25–13:25 | 36 | 17.49 GB |

The five stand far apart from everything else. Even with the thresholds loosened to 2 readings and 30%, no other cell has a run longer than 16 readings. The shortest real run is 36 readings.

## The console

- **The numbers:** A1–A5.
- **Live replay:** runs the real pipeline on the server and streams it to the page with Server-Sent Events. A feed clock and a progress bar advance through the night. Each incident and each sleeping cell appears in a ticker the moment a worker confirms it (2 hours of feed time later, because rows can be 2 hours late). At the end the page checks the replay's answers against the batch run. You choose the speed and the number of workers.
- **Network traffic:** GB per 5 minutes for the whole network, with incident starts marked: red for unplanned, violet for planned.
- **Incidents:** a table you can filter to unplanned, planned or all. Each row shows each cell's own down span and its ticket, and flags windows an incident overlaps without fitting inside. Clicking a row jumps to the incident on the map. The table exports to CSV.
- **All cells over time:** 480 cells × 576 intervals. It has a status view (up, down, partly available, quiet, sleeping, missing, decommissioned) and a traffic view. Maintenance windows are outlined, and you can filter by vendor or cluster, search for a cell or site, hover for the reading and click to pin a cell.
- **Sleeping-cell suspects:** a card for each suspect with its evidence and a chart of today against yesterday that you can hover. Exports to CSV.
- **Handover note:** the note nobody left, written from the results as Markdown. Sleeping cells come first (they need action), then unplanned incidents from worst to least, planned work, windows with no outage, decommissioned cells and feed quality. You can copy or download it.
- **Maintenance windows, data quality and throughput.** A UTC / IST switch applies to every time on the page.

## Change request

The change request (A6 and A7) is still locked. Every rule that is likely to change is in `config.json`, and you can override any of them for one run with `--set`. Examples:

```bash
python -m nightshift.pipeline --set bytes_per_gb=1073741824
```

```bash
python -m nightshift.pipeline --set incident_min_intervals=3
```

```bash
python -m nightshift.pipeline --set missing_row_breaks_down_run=false
```

| key | rule |
|---|---|
| `max_lateness_minutes` | R2 |
| `bytes_per_gb` | R3 |
| `down_avail_sec` | R4 |
| `incident_min_intervals` | R5 |
| `missing_row_breaks_down_run` | R5 |
| `merge_touching_incidents` | R5 |
| `maintenance_tz_offset_minutes` | R6 |
| `prb_scale_by_vendor` | R7 |
| `sleep_*` | sleeping-cell thresholds |

## What I cut

- **Sleeping cells on day 1.** The method compares with yesterday, and day 1 has no yesterday. The brief says the planted cells are on day 2.
- **Persistence.** State lives in memory for one run. There is no database, and a crash means replaying the feed.
- **A live map.** Live replay streams counters and events. The cell map shows the finished run; it does not fill in live.
- **Exact per-reading traffic on the map.** The traffic view uses 10 levels to keep the page small (about 0.7 MB). Exact numbers are in `out/results.json`.
- **More than one replay at a time.** The server allows one replay at a time so a small free instance is not overloaded.
- **Authentication.** The brief asks for no login screen.

## Assumptions

- "2 or more down intervals in a row" means intervals next to each other in time. A missing row between two down readings breaks the run (R4). Nothing here depends on this: no down readings are separated by a gap.
- An incident covers [first down interval, last down interval + 5 min). Incidents are merged only if they share time; incidents that just touch are not merged. Merging touching ones too would also give 21 site incidents here.
- "Fully inside" means window start ≤ incident start and incident end ≤ window end, after converting IST to UTC.

## Layout

```
nightshift/pipeline.py   reader, routing, coordinator, site incidents, outputs, CLI
nightshift/worker.py     per-cell streaming state: parse, R1-R7, sleeping-cell runs, live events
serve.py                 console server + /api/live replay (Server-Sent Events), /health
console/index.html       the console (vanilla JS, canvas + SVG); data.js is generated
config.json              every rule parameter
data/                    the three input files
out/                     answers.json, results.json, bench.json
tests/test_rules.py      rule tests
tools/crosscheck.py      independent pandas check of A1-A4
tools/bench.py           throughput benchmark
render.yaml              Render deployment (free Python web service)
```
