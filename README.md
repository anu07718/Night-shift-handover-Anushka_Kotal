# Night shift handover

A streaming pipeline and a web console for the NOC handover task. The pipeline reads 48 hours of 5-minute cell counters (`kpi_5min.csv`) as a live feed, cleans them, finds incidents and sleeping cells, and writes the data for a one-page console that the next shift can read.

Python 3.10+ standard library only. pandas is used only by the optional cross-check script.

## Run it

```bash
python -m nightshift.pipeline
```

```bash
python -m http.server 8000 -d console
```

Then open http://localhost:8000. You can also open `console/index.html` straight from disk, because the data is loaded with a `<script>` tag and not with `fetch`. There is no login screen.

Other commands:

```bash
python -m unittest -v
```

```bash
python tools/crosscheck.py
```

```bash
python -m nightshift.pipeline --workers 8 --rate 5000
```

- `python -m unittest -v` runs the rule tests (R1–R7 on small synthetic feeds).
- `python tools/crosscheck.py` recomputes A1–A4 in batch with pandas and compares them with the pipeline's output.
- `--rate 5000` replays the feed at 5,000 rows per second, like a live feed. `--workers` overrides the worker count.

## Answers

| | Question | Answer |
|---|---|---|
| A1 | Clean readings after R1 | **272,605** |
| A2 | Total traffic, GB (R3) | **66,150.42** |
| A3 | Unplanned incidents (R4–R6) | **14** |
| A4 | Mean PRB, % (R7) | **42.15** |
| A5 | Sleeping cells | **MH1235-1, MH2313-3, MH6292-2, MH7754-2, MH8722-2** |

The pipeline writes these to `out/answers.json` on every run. They are the same with 1, 2, 3, 4 or 8 workers, and the pandas cross-check gives the same A1–A4.

## The wrong line in the data dictionary

The dictionary says: *"PRB utilisation. ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1."*

The data says otherwise:

| vendor | prb_util mean | max |
|---|---|---|
| ALPHA | 42.09 | 99.5 |
| BRAVO | 42.26 | 99.5 |
| **CHARLIE** | **0.42** | **0.9884** |

**CHARLIE** is the vendor that sends a 0–1 ratio, and BRAVO sends a percentage. The data wins, so the pipeline multiplies CHARLIE's values by 100 (`prb_scale_by_vendor` in `config.json`). For comparison:

- Following the dictionary literally (BRAVO × 100) gives a mean PRB of 1361%, which is impossible.
- Applying no scaling at all gives 33.75%.

## How the pipeline works

```
kpi_5min.csv ──reader──► route by crc32(cell_id) ──► worker 1..N ──► coordinator ──► out/*.json, console/data.js
              (row by row,   (carries the watermark:     (per-cell state,
               never whole)   the latest interval seen)   dedupe, R3–R7)
```

- **The feed.** `nightshift/pipeline.py` reads the CSV one row at a time with `csv.reader` and never loads the whole file. Each row goes to one of N worker processes, chosen by a hash of `cell_id`, so all the state for a cell lives in one worker. The default is N = 4, set in `config.json`. Rows are sent in batches over `multiprocessing` queues.
- **Watermark (R2).** The reader tracks the newest interval it has seen. A row is at most 2 hours late, so a worker treats an interval as final once the watermark is more than 24 intervals past it. Until then the reading is held in a small buffer for its cell. In this file the worst lateness is 115 minutes, and no row arrived after its interval had been finalised (the counter for that is reported).
- **R1 duplicates.** While a reading is buffered, a second row for the same (cell, interval) replaces it if its `ingest_seq` is higher. There are 5,454 duplicates. 2,181 of them carry a different byte counter, so keeping the right one changes the traffic total.
- **R3 traffic.** Final readings are processed in time order for each cell. Volume is this counter minus the previous one. If the counter went down, the cell restarted (74 times) and the volume is the reading itself. A cell's first reading counts as 0. A missing row needs no special handling: the next difference covers the gap.
- **R4/R5 incidents.** A cell is down only when `avail_sec = 0`. Two or more down intervals in a row make a cell incident. A missing row breaks the run, because "a missing row is not down". The coordinator then merges cell incidents on the same site whose time spans overlap: 40 cell incidents become 21 site incidents.
- **R6 planned.** A site incident is planned only if it lies fully inside an approved window for that site. Windows are converted from IST (UTC+05:30) to UTC first. 7 incidents are planned, 14 are unplanned, and 3 approved windows (CHG-99008, CHG-20539, CHG-18933) saw no outage.
- **R7 PRB.** The PRB value is scaled per vendor, and empty values (1,391 of them) are left out of the average.
- **Decommissioned cells.** These 7 cells stop reporting exactly at their `decommissioned_at` time. The console shows that silence as "decommissioned", not as missing or down.

## Sleeping cells: the method

A sleeping cell says it is on but serves nobody at a time when it is normally busy. The worker checks this as each reading becomes final:

1. **Candidate reading:** `avail_sec = 300` (fully available), `rrc_conn = 0` (no users) and a traffic volume of 0.
2. Consecutive candidate readings form a **silent run**. A missing row does not end the run; any reading with users or traffic does.
3. **Baseline:** for each reading in the run, look up the same cell at the same time of day **yesterday** (interval − 288).
4. A run is a suspect if:
   - it is at least 12 readings long (1 hour), and
   - yesterday's baseline exists for at least 80% of its slots, and
   - the cell carried traffic yesterday in at least 80% of those slots.

The last condition removes the decoys: many cells are silent every night at the same hours (about 72 intervals each), and they are quiet at that time on both days. The console shows each suspect with evidence: today's traffic against yesterday's for the whole day, the silent window, how long it lasted, the expected traffic that is missing, and the fact that availability was 300 s while users and bytes were 0.

| cell | silent (UTC, 8 Dec) | readings | missing vs. yesterday |
|---|---|---|---|
| MH1235-1 | 05:20–08:45 | 41 | 12.23 GB |
| MH2313-3 | 07:40–11:20 | 44 | 11.75 GB |
| MH8722-2 | 08:05–12:40 | 55 | 48.61 GB |
| MH6292-2 | 09:10–13:15 | 47 | 34.14 GB |
| MH7754-2 | 10:25–13:25 | 36 | 17.49 GB |

These five are well separated from everything else. The shortest real run is 36 readings, and the longest run that matches yesterday's busy pattern anywhere else is under 17 readings, even with the thresholds loosened to 2 readings and 30%. The method is causal: it only uses data already seen, so it works on a live feed. Day 1 has no "yesterday", so it cannot flag a cell on day 1; the brief says the planted cells are on day 2.

## The console (`console/index.html`)

- **The numbers:** A1–A5 as tiles.
- **Network traffic:** GB per 5 minutes across all cells, with the start of each unplanned incident (red) and planned incident (violet) marked. Hover to see the value and any incidents in progress.
- **Incidents:** a table you can filter to unplanned, planned or all. It shows each down cell's own span, the matching maintenance ticket, and any window an incident overlaps without fitting inside it. Click a row to jump to that incident on the map.
- **All cells over time:** 480 rows × 576 columns. It has a status view (up, down, partly available, quiet, sleeping, missing, decommissioned) and a traffic view. Maintenance windows are drawn as outlines. You can filter by vendor and cluster, change the sort order, hover for the reading, and click to pin a cell.
- **Sleeping-cell suspects:** a card for each suspect with its evidence and a chart of today against yesterday.
- **Maintenance windows** and **data quality**: what each approved window turned out to be, and the counts the cleaning produced.
- A **UTC / IST** switch for every time on the page.

## The change request

The change request (A6, A7) is still locked. Every rule that is likely to change is a setting in `config.json`, so a change should mostly be a config edit and a rerun:

| key | rule |
|---|---|
| `max_lateness_minutes` | R2 lateness bound |
| `bytes_per_gb` | R3 unit (for example 1024³) |
| `prb_scale_by_vendor` | R7 vendor scaling |
| `down_avail_sec` | R4: what counts as down |
| `incident_min_intervals` | R5: run length |
| `missing_row_breaks_down_run` | R5: whether a missing row breaks a run |
| `merge_touching_incidents` | R5: merge incidents that touch but do not overlap |
| `maintenance_tz_offset_minutes` | R6 time zone |
| `sleep_*` | sleeping-cell thresholds |

## Layout

```
nightshift/pipeline.py   reader, routing, coordinator, site incidents, outputs
nightshift/worker.py     per-cell streaming state (R1-R7, sleeping-cell runs)
console/index.html       the console (vanilla JS, canvas + SVG); data.js is generated
config.json              every rule parameter
data/                    the three input files
out/answers.json         the answers + data-quality counts
tests/test_rules.py      rule tests
tools/crosscheck.py      independent pandas check of A1-A4
```

## Assumptions

- "2 or more down intervals in a row" means intervals that are next to each other in time. A missing row between two down readings breaks the run (R4). This does not change the answer here, because no down readings are separated by a gap.
- An incident covers [first down interval, last down interval + 5 min). Two incidents overlap only if they share time; incidents that just touch are not merged. Treating touching incidents as overlapping also gives 21 site incidents here.
- "Fully inside a maintenance window" means window start ≤ incident start and incident end ≤ window end, after converting IST to UTC.
