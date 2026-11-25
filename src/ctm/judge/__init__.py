"""LLM judging of ``text`` criteria (one criterion, one patient, three-way verdict).

* :mod:`ctm.judge.contract` - request / answer records
* :mod:`ctm.judge.facts`    - the fact view behind ``facts_hash`` (+ rendering)
* :mod:`ctm.judge.prompt`   - the judge prompt and answer parsing
* :mod:`ctm.judge.clients`  - local Ollama and cloud Claude clients
* :mod:`ctm.judge.service`  - cache, escalation policy, tiered service
* :mod:`ctm.judge.policy`   - serving order for the demo

See ``docs/results/06_judging.md``.
"""
