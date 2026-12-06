# Live demo

The demo shows the matching pipeline working on records as they arrive. The 1,000-patient sample is replayed
through Kafka into Spark Structured Streaming, and every match change lands in PostgreSQL while the pages
watch. One click sends a prepared record for one patient. Its trace shows the Kafka offset, the micro-batch
that read it, how many of the 27,331 rules the dependency index selected for it, the match change it caused,
and, for a text criterion, the model question and the answer coming back through the stream. Answers come
from the stub judge (marked "stub" on the pages) unless the real model is switched on with a spending cap.

## Prerequisites

- Docker Desktop running, with `ctm-kafka` and `ctm-postgres` healthy (`docker compose up -d kafka postgres`).
- The Spark image (`docker compose build spark`), the processed data and `web_dev.events`
  ([setup/01_data.md](setup/01_data.md)).
- At least 11 GiB available in the Docker VM and 90 GiB free on the data drive (the same for both stream
  profiles: the light one holds less but still took about 9.6 GiB from the host over 30 minutes).

Check all of it without starting anything:

```powershell
.venv\Scripts\python.exe scripts\demo_live.py preflight --port 8893
```

Each line says OK or the exact fix. The exit code is 1 if any line fails. Close browsers and other heavy
programs before the start and keep them closed: a passing check does not stop them from growing afterwards,
and the stream needs its 11 GiB for the whole run. The host should have about 11 GiB available at the start
because in our runs the stream took about 9 to 10 GiB from the host within five minutes.

## Start it 10 minutes before

```powershell
.venv\Scripts\python.exe scripts\demo_live.py start --port 8893 --rate 100 --minutes 30
```

At 100 records per second a micro-batch takes about 3 s, so a record sent from the page is committed 3 to
6 s after the click; 200 per second doubles the batch time and leaves less memory to spare.

`start` runs the stream with the `light` profile by default (4 cores, 16 state partitions, 2 GB driver heap),
sized for 100 records per second; `--profile full` gives the settings of our rate tests (8 cores, 48
partitions, 4 GB). The partition count is fixed by the stream's checkpoint: if `start` says so, run `stop` and
`reset` first, or keep the old count with `--shuffle-partitions 48`. `demo_live.py memory` shows, without
changing anything, how much memory the stream's JVM, its Python workers, Kafka, PostgreSQL and the Docker VM
hold.

To show the real model instead of the stub, add `--judge live --max-usd 0.50` to `start` (at most 1.00; at
most 240 calls unless `--max-requests` says otherwise). On a running stack,
`demo_live.py judge --mode live --max-usd 0.50` switches the worker and `judge --mode stub` switches it back.
The live worker keeps 40 calls for the promised question of each model-question record you send (that one
is asked at once) and asks every other question at 6 per minute, including the many others a sent record
opens, so the "N of M answered" count on the trace rises slowly. The background lasts about 33 minutes;
after that the Model node says "sent records only (reserve)" and the promised question of a sent record is
still answered. Do not add `--max-minutes` shorter than the wait before your slot: it stops
the worker. A red "failed calls" row on the Model node means API errors (see `logs/judge.log`).

The first start builds the starting state (about 2 minutes) and prepares six records (about 1 minute). It
prints the address when it is ready. Open `http://127.0.0.1:8893/?present=1` and leave it on the Live page;
by the time you present, the pipeline has run for a few minutes and the charts have filled.

## Walkthrough (about 3 minutes)

1. **Live page, pipeline diagram.** Records move from the producer through Kafka and Spark to PostgreSQL.
   Point at the events per second, the batch time (a few seconds) and the Kafka lag that stays flat.
2. **Send a record.** In "Send a record", pick the rule-out row and press Send. The trace opens under the
   diagram: Produced (Kafka offset), Read by Spark (batch number), Evaluated, Committed.
3. **The work the index saved.** In Evaluated, point at the rules selected out of 27,331 and the evaluations
   run; only the criteria that read the record's codes were looked at.
4. **The status change.** The trial goes from Candidate to Ruled out; the Changes table flashes the new row.
5. **A model question.** Send the model-question row. Model asked follows within a few seconds of Committed
   and Answer applied 5 to 9 s after it: the answer travels back through Kafka and a later micro-batch
   applies it. Talk over the wait.
6. **Patient page.** Open `/patient?id=<patient id>#<NCT>` with the ids from the trace (a click on an id
   copies it). The timeline ends with the record just sent, and the match shows the criterion and its state.
7. **How it works.** Press `g` then `h`. The diagram follows the same seven steps; the results table holds the
   measured numbers.

## If something goes wrong

| What you see | What to do |
|---|---|
| Send is refused: the record no longer holds | The replay moved on; the list refreshes every 60 s. Pick another row of the same kind. |
| Send a record says "preparing" | The records are still being prepared after a restart; wait a minute. |
| Kafka lag keeps growing | The laptop is busy: close other programs. Restart with a lower `--rate` after `stop`. |
| `start` stops at FAIL checkpoint | The stream's checkpoint has another partition count than the profile: `stop`, `reset`, `start` (about 3 minutes more), or add the `--shuffle-partitions` the line names. |
| `start` says the port is in use | Another program has it: `start --port 8896` and open that port. |
| `start` is slow or stops at a FAIL line | Run `preflight` and follow the fix it prints; the stream logs are in `data/processed/demo_live/logs/`. |
| The top bar shows Stored run | The replay ended (`--minutes`). Run `stop`, `reset`, `start` again. |

## Stop and return to the stored run

```powershell
.venv\Scripts\python.exe scripts\demo_live.py stop     # ends everything start started
.venv\Scripts\python.exe scripts\demo_live.py reset    # optional: drops the live schema, topic and checkpoint
python jobs/12_serve.py --schema stream_judge_1000 --events-schema web_dev --rules full_a_conv3 --port 8893
```

The stored run (`stream_judge_1000`) is never touched by the live demo. Details of the live mode are in
[setup/06_live_demo.md](setup/06_live_demo.md); the pages are described in [web.md](web.md).
