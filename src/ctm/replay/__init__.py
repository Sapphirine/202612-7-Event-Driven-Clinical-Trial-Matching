"""Local replay of patient events through the matching engine (no Kafka, no database).

* :mod:`ctm.replay.source`    - patients and month-by-month event streaming, bursts
* :mod:`ctm.replay.rulesets`  - rules JSONL + trials JSON + disease code sets
* :mod:`ctm.replay.gate`      - event-driven candidate gate (disease index, age timers)
* :mod:`ctm.replay.partition` - replay one set of patients, account five strategies
* :mod:`ctm.replay.runner`    - partitions over processes, merge, report files
* :mod:`ctm.replay.verify`    - really execute the baselines on a subset and compare
* :mod:`ctm.replay.step`      - the per-patient step as a pure function (for Spark)

Runner: ``jobs/06_local_replay.py``. Results: ``docs/results/04_local_replay.md``.
"""

from .gate import CandidateGate
from .partition import STRATEGIES, Partition, ReplayConfig
from .rulesets import RuleSet, TrialMeta, load_ruleset
from .runner import build_metrics, merge, run_partitions, write_outputs

__all__ = ["CandidateGate", "Partition", "ReplayConfig", "RuleSet", "STRATEGIES", "TrialMeta",
           "build_metrics", "load_ruleset", "merge", "run_partitions", "write_outputs"]
