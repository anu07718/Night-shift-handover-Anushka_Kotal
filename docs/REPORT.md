# Night Desk: the whole project, explained simply

*Night shift handover · DIGIPLUS IT campus assessment · Anushka Kotal*

This report explains the whole project in plain language: what the problem was, what the data looked like, what each rule means, how the program works, how the answers were found and checked, and how to talk about it in an interview. No programming background is needed to follow it.

---

## 1. The story in one minute

A mobile network has **480 cells**. A cell is one antenna sector; three cells usually sit on one tower, called a **site**. Every 5 minutes each cell reports how it is doing. One night, the night-shift engineer went home **without writing a handover note**, so the morning team does not know what happened.

My job was to build a program that:

1. **reads the reports like a live feed**, one line at a time, the way they would arrive in real life;
2. **works out what went wrong**: which sites went down, which outages were planned maintenance, and which cells were quietly "asleep";
3. **shows it all on a web page** (the console) that the morning team can open and understand in seconds;
4. **answers seven questions** (A1–A7) with exact numbers.

The finished product is called **Night Desk**. It is live at https://night-shift-handover.onrender.com.

![Night Desk overview](img/overview.png)

---

## 2. The answers

| | Question | Answer | What it means in words |
|---|---|---|---|
| A1 | Clean readings | **272,605** | After throwing away repeated reports, this many real reports are left. |
| A2 | Total traffic | **66,150.42 GB** | All the data users downloaded through all cells over the 48 hours. |
| A3 | Unplanned incidents | **14** | Site outages that were *not* covered by approved maintenance. |
| A4 | Mean PRB | **42.15 %** | On average, cells were using 42% of their radio capacity. |
| A5 | Sleeping cells | **MH1235-1, MH2313-3, MH6292-2, MH7754-2, MH8722-2** | Cells that claimed to be working but served nobody for hours. |
| A6 | Traffic after change | **66,151.30 GB** | Total traffic after applying 108 late reports and requiring 3 down slots per incident. |
| A7 | Unplanned incidents after change | **10** | Unplanned outages after the change request: 5 two-slot blips dropped, 1 new outage added from the late reports. |

---

## 3. The data: three main files, plus the late batch

| File | What is in it | Size |
|---|---|---|
| `kpi_5min.csv` | The 5-minute reports: one line per cell per 5 minutes | 278,059 lines |
| `cells.csv` | The list of cells: site, cluster (area), vendor (maker), band, and whether it was switched off for good | 480 cells |
| `maintenance.csv` | Approved maintenance windows: which site, from when to when, in India time | 10 windows |
| `kpi_late.csv` | Follow-up batch from an offline collector (part of the change request), all more than 2 hours late | 108 lines |

Each report line includes:

- `ts`: which 5-minute slot the report is about (in UTC);
- `cell_id`;
- `avail_sec`: how many of the 300 seconds the cell was working;
- `rrc_conn`: how many users were connected;
- `dl_bytes_total`: a running total of bytes downloaded, like a car's odometer;
- `prb_util`: how busy the radio was;
- `ingest_seq`: the order in which the line arrived.

**The data is deliberately messy**, to test whether we handle real-world problems:

| Problem | How much |
|---|---|
| The same report arriving twice | 5,454 extra copies, and 2,181 of them with *different* numbers |
| Reports arriving late | Up to 115 minutes late |
| Byte counters resetting to zero (a cell restarted) | 74 times |
| Empty PRB values | 1,391 |
| Reports that never arrived | 2,038 |
| Cells switched off permanently mid-feed | 7 |
| One vendor sending PRB in a different unit | All of CHARLIE |

---

## 4. The seven rules, explained with everyday examples

**R1: duplicates.** If the same report arrives twice, keep the one with the higher `ingest_seq`, because it is the later correction.
*Like two versions of the same email: you trust the one sent last.*

**R2: late reports.** A report can arrive up to 2 hours after the time it describes. So we cannot treat a 5-minute slot as finished until 2 hours of newer reports have gone by.
*Like waiting for all exam papers to be handed in before marking: if you mark too early you miss latecomers.*

**R3: traffic.** `dl_bytes_total` only ever goes up, like an odometer. The traffic in one slot is *this reading minus the previous one*. If the number went **down**, the cell restarted and the counter began again from zero, so the traffic is just the new reading. A cell's very first reading counts as 0, because there is nothing to subtract from. 1 GB = 1,000,000,000 bytes.

**R4: what "down" means.** A cell is down only when `avail_sec` is 0, meaning it worked for none of the 300 seconds. **A missing report is not "down"**: it only means we did not hear from the cell.

**R5: incidents.** One down slot could be a blip. **Two or more down slots in a row** make an incident. If several cells on the same site are down at overlapping times, that counts as **one** site incident, not three.

**R6: planned or unplanned.** If an incident falls **completely inside** an approved maintenance window for that site, it was planned work and is not counted as a fault. The windows are written in India time (UTC+5:30), so we convert them to UTC first.
*If an engineer had permission to switch the tower off from 2 to 3 am, an outage from 2:10 to 2:50 is expected. An outage from 1:50 to 2:50 is not, because part of it falls outside the permission.*

**R7: PRB.** PRB is a percentage from 0 to 100. Empty values are skipped when taking the average; they are **not** treated as zero.

---

## 5. The deliberate trap: one line of the data dictionary was wrong

The dictionary said: *"BRAVO sends PRB as a ratio from 0 to 1; ALPHA and CHARLIE send percentages."*

I did not trust it blindly. I measured each vendor's values:

| Vendor | Average | Highest |
|---|---|---|
| ALPHA | 42.09 | 99.5 |
| BRAVO | 42.26 | 99.5 |
| CHARLIE | **0.42** | **0.9884** |

The numbers make it obvious that **CHARLIE** is the one sending ratios, not BRAVO. The brief says "the data wins", so CHARLIE values are multiplied by 100.

If I had followed the dictionary, the average PRB would have come out as **1361%**, which is impossible. If I had ignored the problem, it would have been 33.75%, which is wrong. The correct answer is **42.15%**. I checked every other line of the dictionary against the data the same way, and they all hold.

---

## 6. How the program works

### 6.1 The big picture

```
 kpi_5min.csv ──► Reader ──► Worker 1 ┐
 (one line at       │   ──► Worker 2 ├──► Coordinator ──► answers + console data ──► Web console
  a time)           │   ──► Worker 3 │    (joins sites,
                    └──►    Worker 4 ┘     checks maintenance)
```

Think of a **post office**:

- **The reader** is the person at the door. They open the file and read **one line at a time**, never the whole file at once, just as a live feed would arrive. They glance only at the time and the cell name, and pass the line on unopened.
- **The workers** are four sorting clerks working **at the same time**. Each cell always goes to the same clerk, chosen by a fixed formula on the cell name, so one clerk knows everything about "their" cells. The clerks do the real work: reading each line properly, removing duplicates, calculating traffic, spotting outages and sleeping cells.
- **The coordinator** is the manager at the end. It collects every clerk's findings, merges cell outages into site incidents, checks them against maintenance windows, and writes the answers and the data for the console. Each worker also saves a **checkpoint** in `out/state/` (its cells' clean readings with a quick-jump index, plus every down run of any length) so late changes can be applied without re-reading the main feed.

### 6.2 Handling late and duplicate reports (R1 + R2)

The reader keeps a **watermark**: the newest time it has seen so far. A worker holds each report in a small waiting area. Once the watermark is more than 2 hours (24 slots) past a report's time, nothing more can arrive for that slot, so the report is **final** and gets processed.

While a report waits, if another copy of it arrives, the copy with the higher `ingest_seq` wins. So duplicates and late arrivals are both handled **while streaming**, without ever loading the whole file.

### 6.3 Why four workers, and how much faster it is

| Workers | Lines per second | Speed-up |
|---|---|---|
| 1 | 227,006 | 1.00× |
| 2 | 387,005 | 1.70× |
| 4 | 576,929 | **2.54×** |

**An honest lesson:** my first version made the reader parse every line itself. With 4 workers it was *no faster* than with 1, because the reader was the bottleneck: the clerks were waiting for the door. I measured this, then moved the parsing into the workers. After that, 4 workers became 2.5 times faster.

It is not exactly 4 times faster because one reader still has to read every line in order, and starting the extra processes takes a little time.

---

## 7. Sleeping cells: my own detection method

A **sleeping cell** is the sneakiest fault in a mobile network. It reports that it is fully available, so no alarm goes off, but nobody can connect to it. To the monitoring system it looks healthy, while customers in that area have no service.

**My method, step by step:**

1. **Find suspicious slots.** The cell says it was available all 300 seconds, *but* it had 0 users *and* 0 bytes of traffic.
2. **Join them into runs.** Back-to-back suspicious slots form a "silent run". A missing report does not break the run; a slot with any users or traffic does.
3. **Compare with yesterday.** Look at the **same cell at the same time yesterday**.
4. **Flag it only if all of these hold:**
    - the silence lasted **at least 1 hour**;
    - we have yesterday's data for at least 80% of that time;
    - the cell **was busy** in at least 80% of those slots yesterday.

**Why step 3 matters:** many cells are quiet every night, for example in an industrial area at 2 am. That is normal, not a fault. Comparing with yesterday removes all of those decoys. A cell that is silent *now* but was busy at this hour *yesterday* is genuinely suspicious.

**Results:**

| Cell | Silent from (UTC, 8 Dec) | How long | Traffic it should have carried |
|---|---|---|---|
| MH1235-1 | 05:20 to 08:45 | 3 h 25 min | 12.23 GB |
| MH2313-3 | 07:40 to 11:20 | 3 h 40 min | 11.75 GB |
| MH8722-2 | 08:05 to 12:40 | 4 h 35 min | 48.61 GB |
| MH6292-2 | 09:10 to 13:15 | 4 h 05 min | 34.14 GB |
| MH7754-2 | 10:25 to 13:25 | 3 h 00 min | 17.49 GB |

**How sure am I?** I loosened the thresholds a lot, to 10 minutes and 30%. Even then no other cell had a silent run longer than 16 slots (80 minutes), while the five suspects all had 36 or more. There is a large clear gap, so no borderline guesses were needed. This matters because the brief says wrong guesses cost marks.

The method is also **causal**: it only uses data that has already arrived, so it would work on a truly live feed.

![Sleeping-cell evidence card](img/sleeping-card.png)

---

## 8. Incidents: what actually happened that night

- 40 cell-level outages were found, and they merged into **21 site incidents**.
- **7** of those were fully inside approved maintenance windows (planned).
- **14** were unplanned. This is answer A3.
- **3 maintenance windows saw no outage at all** (CHG-99008, CHG-20539, CHG-18933): work was booked but nothing went down. The console points these out because the morning team may want to check whether the work actually happened.
- Some outages overlapped a window but started before it or ended after it. By rule R6 these are **unplanned**, and the console marks them "overlaps a window but escapes it".

---

## 9. The console: a guided tour

The console opens in any browser with **no login screen**. It is designed as a calm, dark "night desk", with colours reserved for meaning: red for unplanned outages, amber for sleeping cells, and blue for traffic.

| Part | What it shows and why it is useful |
|---|---|
| **Situation report** | The whole night in one sentence, and the answers as big tiles. The first thing a tired morning engineer reads. |
| **The night at a glance** | A 48-hour timeline with one line per affected site. You can see outages, sleeping periods, maintenance windows and switched-off cells, with India's night hours shaded. You understand the night in five seconds. |
| **Incidents table** | Every site incident, with filters (unplanned, planned, all) and CSV export. Clicking a row opens details. |
| **Detail drawer** | For an incident: the site's three cells side by side around the outage. For a cell: its 48-hour status, traffic, availability, call drops and radio load. |
| **Sleeping-cell evidence** | For each suspect, a chart of today against yesterday with the silent stretch highlighted and the missing GB. This is proof, not just a list. |
| **Cell map** | All 480 cells × 576 time slots as a coloured grid (up, partly down, down, quiet, sleeping, missing, switched off), with filters, sorting and search. |
| **Traffic charts** | Total network traffic every 5 minutes, and how many cells were down at each moment. |
| **Live replay** | Replays the night through the real pipeline on the server. A clock runs, and incidents and sleeping cells pop up the moment the program confirms them. |
| **Rule lab** | Change a rule (for example "3 down slots make an incident") and see straight away which answers change. |
| **Change request** | Shows A6 and A7, the late-batch summary, and which incidents were added or dropped with the reason. An **Original / After change** switch flips the whole console between both views. |
| **Scorecard** | Compares vendors and areas: who had the most outage time, drops and load. |
| **Handover note** | **The note the night shift never left**, written automatically: sleeping cells first, then outages from worst to least (plus a change-request note). Copy, download or print it. |
| **Data quality** | How many duplicates, late lines, restarts and empty values were handled. |

Other comforts:

- **Light and dark themes.** The dark "night desk" is easy on the eyes at night, and the light "day desk" is easier to read in a bright morning office. The page follows the computer's own setting, switches with the sun/moon button or the `T` key, and remembers the choice. Alarm colours (red, amber, orange) stay exactly the same in both themes, so their meaning never changes.
- A **UTC ↔ India time** switch.
- **Keyboard shortcuts**: `/` search, `U` time zone, `T` theme, `C` original/after change, `R` replay, `1`–`9` jump to a section, `Esc` close, `?` help.
- The page **works on a phone**.
- It **still works if opened straight from the file** without a server; only live replay and the rule lab need the server.

![The same console in the light theme](img/overview-light.png)

![The night at a glance](img/timeline.png)

![Cell map](img/cell-map.png)

![Rule lab](img/rule-lab.png)

---

## 10. What makes this project stand out (USPs)

1. **It solves the actual problem in the story.** The night shift forgot the handover note, so Night Desk **writes the note**.
2. **It is genuinely live.** The same streaming code can be watched running in the browser.
3. **The change request runs from a checkpoint in ~0.1 seconds.** `nightshift/change.py` reads only `kpi_late.csv`, re-processes only the 36 touched cells out of 480, and re-reads **0** rows from the main feed. Every rule is also a setting in `config.json`, adjustable from `--set`, the rule lab, or `/api/whatif`.
4. **Evidence, not claims.** Every sleeping cell and outage comes with a chart showing *why*.
5. **Checked four independent ways.** The streaming pipeline, a completely separate calculation in pandas, the live replay, and a full merged-feed re-run for the change request (`tools/verify_change.py`) all give the exact same answers — for 1, 2, 3, 4 or 8 workers.
6. **No dependencies.** The pipeline and server use only Python's built-in library, and the console is a single HTML file. There is nothing to install and nothing to break.
7. **Measured, honest engineering.** Real speed numbers, a documented bottleneck that was found and fixed, and a clear list of what was cut.

---

## 11. How I made sure it is correct

| Check | What it proves | Result |
|---|---|---|
| Rule tests (`python -m unittest -v`) | Each rule R1–R7 and the incremental change request behave correctly on tiny hand-made examples | 6/6 pass |
| Pandas cross-check (`tools/crosscheck.py`) | A completely different method gives the same A1–A4 (and an independent pandas run matches A6–A7) | Identical |
| Change verification (`tools/verify_change.py`) | Incremental change from the checkpoint equals a full re-run over a merged feed (answers, incidents, cells, scorecard) | Identical |
| Runs with 1, 2, 3, 4 and 8 workers | Splitting the work does not change the answers (nor the checkpointed change result) | Identical |
| Live replay, locally and on Render | The live streaming mode gives the same answers | Identical |
| Threshold sweep for sleeping cells | The five suspects are clearly separated from everything else | Gap of 16 vs 36+ slots |
| Browser tests (Playwright) | The console loads with no errors and every button works | Pass |

---

## 12. Deployment

The project runs on **Render** (free plan) at https://night-shift-handover.onrender.com.

- When code is pushed to the `main` branch, Render automatically rebuilds the site. The build runs the main pipeline and then applies the change request from its checkpoint (`python -m nightshift.pipeline && python -m nightshift.change`), and then `serve.py` serves the console.
- `render.yaml` in the repository holds this setup.
- `/health` lets Render check that the site is alive.
- On the free plan the site sleeps when unused, so the first visit can take about a minute.

---

## 13. The change request (A6 and A7)

The change request had two parts, saved in `change_request.json`:

1. **Late rows:** an offline collector finally sent what it held in `data/kpi_late.csv` (**108 rows**, all more than 2 hours late). Some fill missing gaps and some replace earlier readings; rule R1 (higher `ingest_seq` wins) still applies.
2. **Stricter incident rule:** an incident now needs **3 down slots in a row** instead of 2.

It also asked not to re-read the whole 278,059-line feed.

```
python -m nightshift.change
```

| | Before | After |
|---|---|---|
| Total traffic | 66,150.42 GB (A2) | **66,151.30 GB (A6)** |
| Unplanned incidents | 14 (A3) | **10 (A7)** |
| Clean readings | 272,605 | 272,683 |
| Mean PRB | 42.15 % | 42.14 % |
| Sleeping cells | 5 | the same 5 |

**What changed and why:**

- **What was in the late batch:** every row in `kpi_late.csv` has a higher `ingest_seq` than the original feed, so R1 keeps all 108. **78 rows** fill gaps (on `MH4189-1/2/3` on 7 Dec, 18:00–18:45 UTC, and `MH5190-1/2/3` on 8 Dec, 08:00–09:15 UTC), and **30 rows** replace the final 23:55 readings of 30 cells with higher byte counters (+0.89 GB total).
- **Why A7 is 10:** the 3-slot rule drops 5 brief two-slot outages (`MH3168`, `MH3602`, `MH1057`, `MH8136`, `MH9928`), taking 14 down to 9. Then the newly filled `MH5190` rows reveal a 50-minute unplanned outage across all three cells (08:15–09:05 UTC), bringing 9 up to **10**.

**How it avoids re-reading the feed:**

- The normal run writes a **checkpoint** (`out/state/`): one file per worker with every cell's clean readings and an offset index, plus every down run of any length (even 1- or 2-slot runs).
- `nightshift/change.py` reads **only** `kpi_late.csv` (0 rows re-read from `kpi_5min.csv`), jumps straight to the **36 touched cells** out of 480, merges their late rows using R1, and re-runs them through the exact same `Worker` code.
- The 3-slot incident filter runs over the kept down runs of all 480 cells, so the other 444 cells need no re-processing at all.
- It finishes in **~0.12 seconds** and writes `out/answers_after.json`, `out/results_after.json`, and `console/data_after.js`.

![Change request section](img/change-request.png)

Because every rule is also a setting in `config.json`, any other rule change can be tested the same way (`--set KEY=VALUE`), in the console's **Rule lab**, or via `GET /api/whatif`.

---

## 14. What I deliberately left out

- **Sleeping cells on day 1**: there is no "yesterday" to compare with, and the brief plants them on day 2.
- **Crash recovery mid-stream / database**: everything runs in memory and the checkpoint is saved at the end of a run.
- **Stacking change requests**: `nightshift/change.py` always runs from the original checkpoint and does not overwrite it, so multiple changes would be combined in one call rather than stacked.
- **Live updates on the map**: the map shows the finished run, while the live replay shows the events as they stream.
- **A login screen**: the brief said not to have one.

---

## 15. Preparing for the interview

**"Walk me through your code."** Follow the post-office picture in section 6:

- `nightshift/pipeline.py` holds the reader (`stream`), the coordinator (`run`, `site_incidents`) and the command line.
- `nightshift/worker.py` holds the clerks (`Worker`, `CellState`), where R1–R7 and the sleeping-cell runs happen.
- `nightshift/change.py` handles change requests from the `out/state/` checkpoint without re-reading the feed.
- `serve.py` is the web server.
- `console/index.html` is the page.

**"How did you handle the change request without re-reading the whole feed?"** The normal run leaves a per-worker checkpoint in `out/state/` with a byte-offset index per cell and every down run of any length. `nightshift/change.py` streams only `kpi_late.csv`, seeks directly to the 36 touched cells, merges their late rows via R1, and filters all cells' kept down runs by the new 3-interval minimum — re-reading 0 feed rows in ~0.12 s.

**"Change something live."** Most changes are one setting:

| Asked to… | Do this |
|---|---|
| Make incidents need 3 slots | `--set incident_min_intervals=3` |
| Treat a missing report as breaking nothing | `--set missing_row_breaks_down_run=false` |
| Use binary GB | `--set bytes_per_gb=1073741824` |
| Make sleeping detection stricter | `--set sleep_min_intervals=24` |
| Change the late-arrival limit | `--set max_lateness_minutes=60` |

For a change in logic, the right places are:

- `Worker._process` in `worker.py` for per-reading rules;
- `site_incidents` in `pipeline.py` for merging and planned/unplanned.

**"Why did 4 workers not give 4× speed?"** One reader must read every line in order, and that part cannot be split. Starting processes also costs time. I measured it and moved parsing into the workers to reduce the reader's share of the work.

**"How do you know the sleeping cells are right?"** They are compared with the same cell at the same time yesterday. They are separated from every other cell by a wide gap, even with loose thresholds. And each one has a visible chart as evidence.

**"What was wrong in the dictionary?"** It named BRAVO as the vendor sending a 0–1 ratio, but the data shows it is CHARLIE (an average of 0.42 and a maximum under 1). Following the dictionary would give an impossible 1361%.

---

## 16. File map

| File | In one line |
|---|---|
| `nightshift/pipeline.py` | Reads the feed, routes lines to workers, joins the results, writes the answers and checkpoint |
| `nightshift/worker.py` | Per-cell brain: duplicates, traffic, outages, PRB, sleeping cells |
| `nightshift/change.py` | Applies late rows and rule overrides from the checkpoint without re-reading the feed |
| `change_request.json` | Defines the change request (`data/kpi_late.csv` and `incident_min_intervals = 3`) |
| `serve.py` | Web server: console, live replay, rule lab, change summary, JSON API |
| `console/index.html` | The whole console in one file (loads `data.js` and `data_after.js`) |
| `config.json` | Every rule as a setting |
| `tests/test_rules.py` | Tests for each rule and the incremental change request |
| `tools/crosscheck.py` | Independent check in pandas |
| `tools/verify_change.py` | Proves the incremental change matches a full re-run over a merged feed |
| `tools/bench.py` | Speed measurement |
| `render.yaml` | Deployment settings |
| `README.md` | Technical summary and how to run |
