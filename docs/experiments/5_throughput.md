# Experiment 5: how many events per second does the stream sustain?

## Question

Patient events arrive at some rate. Up to which arrival rate does the streaming pipeline (Kafka, Spark Structured Streaming, PostgreSQL) keep up with the full rule set, where does the time go, and what do more patients or more Kafka partitions change?

## Setup

| | |
|---|---|
| Rules | full rule set: 1,795 trials, 27,331 criteria |
| Patients | all 22,901; for the scale test a load-test population cloned from them, 45,802 patients (used only for timing, never for matching results) |
| Input | a producer sends events at a fixed rate; each rate is held for 420 s and measured over the last 300 s |
| Sustained | the backlog grows by less than 5% of the input rate |
| Stream settings | 16 cores, 48 state partitions, at most 200,000 messages per micro-batch, RocksDB state store, parallel staging write and one merge transaction per batch |
| Model answers | none; judge requests are written but not answered |
| Hardware | one laptop (24 cores, 31.4 GB) shared by Kafka, Spark, PostgreSQL and the producer; Docker VM 15.3 GiB |

## Result

**1,000 events/s is sustained with all patients; 1,400 events/s is the first rate that is not (nothing in between was tried). Twice the patients sustained 500 events/s but not 800.**

| Arrival rate (events/s) | 600 | 1,000 | 1,400 | 1,800 |
|---|---|---|---|---|
| Processed rate | 553.9 | 1,076.9 | 1,146.9 | 1,333.3 |
| Batch time, median (s) | 27.0 | 57.1 | 104.3 | 159.4 |
| Events per batch, median | 15,956 | 55,877 | 107,927 | 199,953 (cap) |
| Latency p50 / p95 (s) | 39 / 53 | 83 / 110 | 130 / 200 | 250 / 320 |
| Merge share of batch time | 19% | 24% | 32% | 35% |
| Backlog slope (events/s) | 17.3 | 28.9 | 248.4 | 640.7 |
| Verdict | sustained | sustained | not sustained | inconclusive, backlog growing |

![Input and processed rate, and event-to-commit latency, per step of the rate ladder](../figures/exp5_rate_ladder.png)

*All 22,901 patients, one Kafka partition, at most 200,000 messages per micro-batch. Left: input and processed rate over the measured window of each step; x marks a step not sustained or inconclusive. Right: event-to-commit latency, p50 / p95 / max, log scale.*

The ceiling comes from how batch time grows with batch size: roughly as size^0.72, so larger batches are cheaper per event because each patient's state is read and written once per batch. A fixed arrival rate settles where the batch time matches the events that arrive during it; with the 200,000-message cap that point exists up to about 1,300 events/s. Higher rates cost latency, about 1.5 batch times.

![Batch time against events per batch, all runs](../figures/exp5_batch_cost.png)

*Every micro-batch with events of the ladder, the 1- and 4-partition runs and the cloned 2x population; Spark trigger time against events applied, log-log.*

- Where the time goes: the stateful step (Kafka read, shuffle, per-patient engine, state read and write) takes 61-86% of a batch, the staging write 4-9%, the single merge transaction into PostgreSQL 7-35%, growing with batch and table size.
- With 45,802 patients the batch cost curve is the same; 500 events/s was sustained (median latency 16 s) and 800 was not within its 170 s window.
- Four Kafka partitions read near the head of the log give the same results as one partition and as the offline replay (121,222 status changes on the 1,000-patient check, 0 different final states, 0 rows dropped by the watermark), at the same throughput.
- Memory was not the limit (Spark container at most 11.0 GiB); disk was.

For scale: the same pipeline on the 100-trial pilot rule set processed the whole ten-year replay as a backlog at about 29,600 events/s, and at demo speed (one simulated month in about 10 s) its median event-to-result latency was 1.8 s. The full rule set has about 20 times as many tracked pairs and 25 times as many criteria to re-evaluate per event.

## What it does not show

- The 4x population (91,604 patients) and 8 partitions were not run for lack of disk; the 2x result rests on one run of two steps.
- Other batch caps were not measured; a higher cap would likely raise the ceiling at higher latency.
- The ladder moves through simulated time, so later steps also have larger patient states; the effects of rate and of state size are not separated. Runs cover at most the first 15 simulated months.
- With several partitions only reading near the head was tested, not catching up a backlog.
- One `pair_status.blocking` value differed between the 1- and 4-partition schemas; the cause in the sink was found and fixed, but no run was repeated with the fix.
- Everything shares one laptop; nothing here says how a cluster would behave.

## Reproduce

Kafka and PostgreSQL must be running; run names must start with `exp5`.

```powershell
.venv\Scripts\python.exe scripts\exp5_ladder.py init --name exp5_l1 --schema exp5_l1
.venv\Scripts\python.exe scripts\exp5_ladder.py run --name exp5_l1 --schema exp5_l1 --topic patient-events-exp5-l1 --schedule 600:420,1000:420,1400:420,1800:420 --tail-to 2018-02-01
.venv\Scripts\python.exe scripts\exp5_ladder.py run --name exp5_p4 --schema exp5_p4 --topic patient-events-exp5-p4 --partitions 4 --init-from exp5_l1 --reset-schema --schedule 500:300,800:290 --tail-to 2017-02-01
# cloned load-test population, then its run
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp5_clone_population.py --copies 4 --replay-last-month 2017-06 --out data\processed\stream\exp5\clones_x4
.venv\Scripts\python.exe scripts\exp5_ladder.py init --name exp5_s2 --schema exp5_s2 --no-initial-rows --events data/processed/stream/exp5/clones_x4/events --patients data/processed/stream/exp5/clones_x4/patients --patients-file data/processed/stream/exp5/clones_x4/patients_x2.txt
.venv\Scripts\python.exe scripts\exp5_ladder.py run --name exp5_s2 --schema exp5_s2 --topic patient-events-exp5-s2 --events data/processed/stream/exp5/clones_x4/events --patients-file data/processed/stream/exp5/clones_x4/patients_x2.txt --schedule 500:300,800:290
# tables and figures
.venv\Scripts\python.exe scripts\exp5_report.py --runs exp5_l1 exp5_p1 exp5_p4 exp5_s2 --warmup-s 120 --figures --ladder exp5_l1 --scale exp5_l1 exp5_p1 exp5_p4 exp5_s2
# clean up a run
.venv\Scripts\python.exe scripts\exp5_ladder.py clean --name exp5_l1 --schema exp5_l1 --topic patient-events-exp5-l1
```
