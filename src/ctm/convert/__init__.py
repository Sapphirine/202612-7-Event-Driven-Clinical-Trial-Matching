"""LLM conversion of eligibility criteria into rule format v1.

Modules:

* :mod:`ctm.convert.catalogue` - the grounding catalogue built from the patient
  code vocabulary (the only concepts the LLM may reference).
* :mod:`ctm.convert.expand`    - turns an LLM item (catalogue references) into a
  validated rule-format-v1 record with real ``SYSTEM:code`` lists.
* :mod:`ctm.convert.prompt`    - system prompt, user / repair messages.
* :mod:`ctm.convert.llm`       - Anthropic client, prices, spend ledger and guard.
* :mod:`ctm.convert.pipeline`  - work units, ordinary and Batch API runs, resume.
* :mod:`ctm.convert.select`    - pilot trial / criteria selection.
* :mod:`ctm.convert.render`    - plain-English rendering of an expression.
* :mod:`ctm.convert.checks`    - statistics and execution sanity checks.

See ``docs/validation.md`` (rule conversion).
"""
