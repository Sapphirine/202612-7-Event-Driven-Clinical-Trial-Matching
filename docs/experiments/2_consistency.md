# Experiment 2: does the incremental engine miss anything?

## Question

The engine never recomputes a patient from scratch; it re-evaluates only what an event or a timer can affect. Does its state always equal a full recomputation, and what goes wrong without timers?

## Setup

| | |
|---|---|
| Patients | stratified 5% sample: 1,145 of 22,901 patients (seed 6893), 884,681 replayed events |
| Trials | full rule set: 1,795 trials, 27,331 criteria; 3,387 time-dependent rules |
| Checkpoints | 20, every six simulated months; at each, every sampled patient is recomputed from scratch and compared criterion by criterion and pair by pair |
| Runs | timers on; timers off; same patients and checkpoints |
| Model answers | none; text criteria are compared as "unknown" on both sides |
| Hardware | one laptop, 4 worker processes under an 8 GB memory cap; about 11 minutes per run |

Time-dependent rules fall into four kinds: an age boundary, a look-back time window, a minimum duration ("at least N days ago"), and rules that mix two of these. With timers on, the engine computes for each such result the moment it will change on its own and wakes the patient then.

## Result

**With timers on: 0 differences in 35.7M criterion results and 2.7M trial statuses. With timers off: 304,299 wrong criterion results, all on time-dependent rules, and the share wrong keeps growing over the ten years.**

| Kind of result | Compared | Wrong, timers on | Wrong, timers off | Share wrong, timers off |
|---|---|---|---|---|
| Time window | 2,270,403 | 0 | 159,434 | 7.02% |
| Age boundary | 2,324,285 | 0 | 93,805 | 4.04% |
| Minimum days | 288,128 | 0 | 44,428 | 15.42% |
| Two kinds mixed | 115,566 | 0 | 6,632 | 5.74% |
| All other results (rules, text, human, not in the data) | 30,535,517 | 0 | 0 | 0 |
| Trial statuses (status and items left) | 2,725,597 | 0 | 240,072 | |

Without timers, the wrong share of time-dependent results is 1.33% after six months and 8.83% at the end of the ten years. Window errors appear first, because a window closes weeks or months after the record that opened it; age errors grow almost linearly, one missed birthday per patient per year. Minimum-duration rules have the highest share wrong: they turn from "not yet" to "met" exactly when no event is expected.

Of the 240,072 wrong trial statuses, 140,458 have the right status but the wrong number of items left; 66,612 are ruled out where recomputation says possible, and 32,886 the other way round.

The same engine was checked in other configurations with the same outcome: a second run on 1,000 patients (31.7M criterion results, 0 different), all 22,901 patients with 5% compared at each checkpoint (33.8M results, 0 different), and a run with real model answers on the 1,000-patient sample (3,955,384 criterion results, 0 different). The per-record and per-batch engines agree on every trial status.

## What it does not show

- All 22,901 patients were not run with every patient compared; that would take about 6 hours per run under the memory cap.
- Text criteria are compared only as "unknown" in these runs.
- Causes are assigned per rule, not per wrong result: a wrong result of an age rule counts as age even if the rule also has a part that does not depend on time.
- Other parts of the engine (wildcard handling in the dependency index, dropping stale answers) have no switch, so no ablation was run for them.

## Reproduce

```powershell
$env:ARROW_DEFAULT_MEMORY_POOL = "system"
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 8 -- .venv\Scripts\python.exe jobs\06_local_replay.py --rules full_a_conv3 --sample 1145 --workers 4 --parts 70 --balance --cascade --consistency-fraction 1.0 --no-status-changes --run-name exp2_full_1145p
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 8 -- .venv\Scripts\python.exe jobs\06_local_replay.py --rules full_a_conv3 --sample 1145 --workers 4 --parts 70 --balance --cascade --no-timers --consistency-fraction 1.0 --no-status-changes --run-name exp2_full_1145p_notimers
```

Results per cause and per checkpoint are in `metrics.json` under `consistency`.
