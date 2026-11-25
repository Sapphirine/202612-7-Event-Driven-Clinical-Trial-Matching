"""Shared settings of the streaming layer (topics, window, defaults).

Everything here works both on the Windows host and inside the ``spark``
container; connection settings come from environment variables with the
defaults of ``docker-compose.yml``.
"""

from __future__ import annotations

import os
from dataclasses import asdict, dataclass, field
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
IN_CONTAINER = Path("/.dockerenv").exists()

EVENTS_TOPIC = "patient-events"
TRIALS_TOPIC = "trial-updates"
# One partition: a single totally ordered log keeps Spark's global event-time watermark exact under
# any micro-batch split (see ctm.stream.topics and docs/results/05_streaming.md, the section on
# the number of partitions).
EVENTS_PARTITIONS = 1
TRIALS_PARTITIONS = 4

WINDOW_START = "2016-11-01T00:00:00Z"
WINDOW_END = "2026-11-01T00:00:00Z"

RULES_V2 = "data/processed/rules/pilot_v2/criteria_rules.jsonl"
TRIALS_V2 = "data/processed/rules/pilot_v2/trials.json"
EVENTS_DIR = "data/processed/events"
PATIENTS_DIR = "data/processed/patients"
MANIFEST = "data/processed/events/_MANIFEST.json"

SCRATCH = Path("/scratch/ctm_stream") if IN_CONTAINER else REPO / "data/processed/stream/_local"


def kafka_bootstrap() -> str:
    return os.getenv("KAFKA_BOOTSTRAP", "kafka:19092" if IN_CONTAINER else "127.0.0.1:9092")


def pg_dsn() -> str:
    host = os.getenv("PG_HOST", "postgres" if IN_CONTAINER else "127.0.0.1")
    port = os.getenv("PG_PORT", "5432" if IN_CONTAINER else os.getenv("POSTGRES_PORT", "5434"))
    db = os.getenv("POSTGRES_DB", "ctm")
    user = os.getenv("POSTGRES_USER", "ctm")
    pw = os.getenv("POSTGRES_PASSWORD", "ctm_dev")
    return f"host={host} port={port} dbname={db} user={user} password={pw}"


def repo_path(p: str | Path) -> str:
    """Relative paths are taken from the repository root (works on host and in the container)."""
    p = Path(p)
    return str(p if p.is_absolute() else REPO / p)


@dataclass(frozen=True)
class EngineConfig:
    """What the step context is built from (the R4 configuration by default)."""

    rules: str = RULES_V2
    trials: str | None = TRIALS_V2
    manifest: str = MANIFEST
    gate: str = "now"
    window_start: str = WINDOW_START
    window_end: str = WINDOW_END
    use_timers: bool = True
    lazy_text: bool = True          # the cascade
    untrack_at_death: bool = True

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True)
class ProcessorConfig:
    """Options of the stateful operator (besides the engine)."""

    engine: EngineConfig = field(default_factory=EngineConfig)
    horizon: str | None = WINDOW_END   # never advance a patient beyond this time (None = no limit)
    step_mode: str = "session"         # "session" (load once per key and batch) or "pure" (patient_step per burst)
    judge_hash: bool = True            # compute the dependency-facts hash of every judge request
    compress_level: int = 1            # zlib level of the stored blob (0 = plain JSON; see docs/results/05)
    async_judge: bool = False          # text criteria wait for judge answers (requests out, answers in)
    facts_view: bool = True            # async_judge: attach the readable fact view to every request

    def to_dict(self) -> dict:
        d = asdict(self)
        return d
