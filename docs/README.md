# Documentation

| Document | What it covers |
|---|---|
| [architecture.md](architecture.md) | how the system works: offline rule conversion, the per-patient engine, the stream, the judge loop, trial updates, the store, the pages and the live demo mode |
| [design/rule_format.md](design/rule_format.md) | the rule format v1.1, with worked examples |
| [experiments/](experiments/README.md) | the six experiments, one note each |
| [validation.md](validation.md) | stream against offline replay, rule conversion checks, judge checks, live demo measurements, cost |
| [web.md](web.md) | the read-only API and the pages |
| [demo.md](demo.md) | running the live demo |
| [runs.md](runs.md) | the internal names of rule sets, replay runs, stream schemas and topics used in commands |

Setup guides, in the order a new machine needs them:

| Guide | |
|---|---|
| [setup/01_data.md](setup/01_data.md) | downloading the registry and the evaluation data; licences |
| [setup/02_runtime.md](setup/02_runtime.md) | Kafka, PostgreSQL and Spark in Docker |
| [setup/03_synthea.md](setup/03_synthea.md) | generating the synthetic patients and the event table |
| [setup/04_models.md](setup/04_models.md) | model keys, the optional local model, Batch API notes |
| [setup/05_restore_demo.md](setup/05_restore_demo.md) | restoring the demo from the data package, on any machine with Docker |

Figures used by the experiment notes are in [figures/](figures/).
