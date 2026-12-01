"""Trial update stream: new and changed trials are matched against the existing patients.

``study``      ClinicalTrials.gov study JSON -> trial record and ``trial-updates`` message
``resolve``    scope, criteria splitting, rules from existing conversions, version hash
``match``      evaluate trial versions against patient states at one simulated time; pair diffs
``store``      PostgreSQL tables of the consumer (own schema) and the per-batch transaction
``consumer``   one micro-batch of update messages -> evaluated versions -> database (Spark-free core)
``spark``      patient snapshot job and the Structured Streaming query (runs in the spark container)
``reference``  the same trials evaluated from scratch on the host (correctness check)
``estimate``   counted cost estimate of converting the criteria that have no conversion yet
"""
