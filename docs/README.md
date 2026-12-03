# Documentation

| Document | What it covers |
|---|---|
| [architecture.md](architecture.md) | how the system works: offline rule conversion, the per-patient engine, the stream, the judge loop, trial updates, the store and the pages |
| [design/rule_format.md](design/rule_format.md) | the rule format v1.1, with worked examples |
| [experiments/](experiments/README.md) | the six experiments, one note each |
| [validation.md](validation.md) | stream against offline replay, rule conversion checks, judge checks, cost |
| [web.md](web.md) | the read-only API and the pages |

Setup guides, in the order a new machine needs them:

| Guide | |
|---|---|
| [setup/01_data.md](setup/01_data.md) | downloading the registry and the evaluation data; licences |
| [setup/02_runtime.md](setup/02_runtime.md) | Kafka, PostgreSQL and Spark in Docker |
| [setup/03_synthea.md](setup/03_synthea.md) | generating the synthetic patients and the event table |
| [setup/04_models.md](setup/04_models.md) | model keys, the optional local model, Batch API notes |
| [setup/05_demo_on_mac.md](setup/05_demo_on_mac.md) | a self-contained demo copy on a Mac |
| [setup/06_live_demo.md](setup/06_live_demo.md) | the live demo |

Figures used by the experiment notes are in [figures/](figures/).
