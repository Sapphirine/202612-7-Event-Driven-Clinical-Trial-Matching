# Web pages

Four pages served by `jobs/12_serve.py` (FastAPI, `src/ctm/api/`). Plain HTML, CSS and JavaScript in
`web/`; no build step, nothing loaded from outside the service.

## Serve

Stored run (a finished stream in PostgreSQL):

```
python jobs/12_serve.py --schema stream_judge_1000 --events-schema web_dev --rules full_a_conv3 --port 8893
```

Live run (the stream is running; Kafka offsets and the "Send a record" controls):

```
python jobs/12_serve.py --schema stream_live --events-schema web_dev --rules full_a_conv3 --topic patient-events-live --demo-controls --port 8893
```

`scripts/demo_live.py start` starts this service together with the stream (default port 8893, `--port` to
change it); see [setup/06_live_demo.md](setup/06_live_demo.md).

The top bar says which one is shown: `Live` (a batch committed in the last 15 s, or `/api/pipeline` reports
`mode: "live"`), `Stored run · <date>`, or `Offline` when the service stops answering. The service binds to
loopback only.

## Pages

| Path | Focus | Also on the page |
|---|---|---|
| `/` Live | Pipeline diagram: Producer, Kafka, Spark, PostgreSQL, Model | Send a record and its trace, key figures, candidates by items left to confirm, throughput / latency / matches charts, Changes table with filters, top trials, recent model decisions, last simulated month |
| `/patient?id=<uuid>` | Timeline of records and match changes; arrow keys move the month | Matches (candidates / ruled out, details on click), records table |
| `/query?trial=<NCT>` | Candidate table of one trial | Matches by disease (click filters the list), criteria and the rule each became; Registry tab |
| `/how` | Architecture diagram that follows the seven steps | Results table (claim, result, detail, limit) |

`#<NCT>` after a patient URL opens that match.

## Vocabulary and colour

The pages say "Candidate" and "Ruled out", never the engine's raw status names; the map from raw status to
state comes from `present.STATE_WORDS` via `/api/capabilities`. "N to confirm" counts the items still open on
a candidate.

Each hue has one meaning on every page, chart, chip and diagram:

| Hue | Meaning |
|---|---|
| blue | candidate, selected, link |
| magenta | the model: questions, answers, changes decided by an answer |
| orange | time: timers, changes decided by time passing |
| green | live / healthy only |
| red | errors only |
| neutral with × | ruled out |

Every state chip carries a mark and a word, so nothing depends on colour alone. Record kinds on the patient
timeline use their own set (lab and visit in grey, diagnosis, medication, procedure in three further hues).
Colours are CSS variables in `web/static/app.css`; the light and dark sets were checked with a colour-vision
validator for the categorical uses.

## Themes, presenter mode, keyboard

- Theme: follows the system setting; the sun/moon button in the top bar overrides it and is remembered in
  `localStorage` (`ctmTheme`); `?theme=dark` or `?theme=light` in the URL sets it too.
- Presenter mode: `?present=1` (or "Presenter" in the footer) enlarges type and leaves only the pipeline, the
  trace and the changes on Live. `?present=0` turns it off. Works in both themes.
- Keyboard: `/` search, `g` then `l` / `p` / `t` / `h` switches page, `?` shows the list, `Esc` closes it,
  arrow keys move along the patient timeline. Ids in mono with a copy cursor copy the full id on click.
- Motion (counters, moving records on the diagram edges, row flashes) is switched off under
  `prefers-reduced-motion`.

## Endpoints the pages use

| Endpoint | Used by |
|---|---|
| `/api/health` | liveness check |
| `/api/meta`, `/api/capabilities` | every page (data set, rule set, optional routes, status words) |
| `/api/dashboard` | Live, every 2 s; cached per micro-batch |
| `/api/pipeline` | Live diagram (optional: Kafka block, stream, store, model queue) |
| `/api/batch_flow` | Live matches chart |
| `/api/trials`, `/api/trials/{nct}`, `/api/registry` | Trials; Live top trials |
| `/api/patients`, `/api/patients/{pid}`, `.../pairs/{nct}`, `.../events`, `.../event_summary`, `.../timeline` | Patients |
| `/api/explain` | How it works |
| `/api/demo/scenarios`, `POST /api/demo/events`, `/api/trace/{event_id}` | Send a record (only with `--demo-controls`) |

Optional routes are looked up in `/api/capabilities` first, so a missing route never produces a failed
request. Without the demo routes the "Send a record" panel is not shown.

## Send a record

The list on Live (collapsible, the choice is remembered) shows prepared records: kind, patient, trial, record,
expected effect. Send writes one record to Kafka. The trace is drawn in the diagram's lower row: the stages
(Produced, Read by Spark, Evaluated, Committed, Model asked, Answer applied, each with its time since the record
was produced and one figure) left of the Model node, the result right of it, while the diagram lights the node
the record has reached. Below 880 px the trace is a card under the diagram. Before any Send the row holds the
empty stage list; without demo controls it shows the last batch with records. The question the record was
prepared for is followed by itself, with the criterion, verdict, model, confidence, the model's evidence and the
resulting change; the other questions show as "N of M answered" (applied and superseded apart). The last trace
is kept for the browser tab until "clear".

On a patient, the records prepared for that patient sit under the timeline as one line ("2 prepared records")
that opens into the same list; after a Send the timeline and the match lists are fetched again and the sent
record's match is opened.

While the service is still computing the list, `/api/demo/scenarios` answers 202 (or 503); the pages show
placeholder rows on Live and ask again every 2 s.

The Model node's "open questions" counts questions no model has answered yet; only a share of pairs is ever
judged, so the number stays large. Its subtitle is the model id, or "stub, no model call".

## Fonts

Geist and Geist Mono (variable, SIL Open Font License in `web/static/fonts/OFL.txt`) are served from
`web/static/fonts/`. The fallback stack is scaled to Geist's metrics so text does not move when they load.

## Tests

`pytest -q tests/api` (set `CTM_WEB_TEST_SCHEMA` to a schema with a finished run for the database tests).
The page tests check that no page loads anything from outside the service, that no page uses the raw status
words, and that stub answers stay marked.
