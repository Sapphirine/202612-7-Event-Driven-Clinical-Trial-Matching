"""Settings of the web API (environment variables, with command-line overrides in jobs/12_serve.py).

| variable                 | default     | meaning                                                        |
|--------------------------|-------------|----------------------------------------------------------------|
| ``CTM_WEB_SCHEMA``       | ``web_dev`` | schema with the stream's tables (``stream``, ``stream_demo``…) |
| ``CTM_WEB_EVENTS_SCHEMA``| ``web_dev`` | schema with the ``events`` table (``scripts/web_load_events``) |
| ``CTM_WEB_HOST``         | 127.0.0.1   | bind address (only loopback is accepted)                        |
| ``CTM_WEB_PORT``         | 8893        |                                                                |
| ``CTM_WEB_RULES``        | ``pilot_v2``| rule set the stream ran with (``full_a_conv3`` for ``stream_judge_1000``) or a JSONL path |
| ``CTM_WEB_TOPIC``        | none        | event topic of the stream (Kafka offsets in ``GET /api/pipeline``) |
| ``CTM_WEB_DEMO_CONTROLS``| ``0``       | ``1``: live demo controls (``/api/demo/*``, ``/api/trace/*``); see docs/demo.md  |
| ``PG_HOST``/``PG_PORT``/``POSTGRES_*`` | see :func:`ctm.stream.config.pg_dsn` | read from ``.env``   |

The database password is only ever read from the environment / ``.env`` and never printed.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
WEB_DIR = REPO / "web"
DATA = REPO / "data" / "processed"

_NAME = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
LOOPBACK = {"127.0.0.1", "localhost", "::1"}


def check_schema(name: str) -> str:
    """Schema names go into SQL text, so only plain lower-case identifiers are allowed."""
    if not isinstance(name, str) or not _NAME.match(name):
        raise ValueError(f"bad schema name {name!r}")
    return name


def load_env() -> None:
    """Load ``.env`` from the repository root into ``os.environ`` (existing variables win)."""
    try:
        from dotenv import load_dotenv
    except ImportError:  # pragma: no cover
        return
    p = REPO / ".env"
    if p.is_file():
        load_dotenv(p, override=False)


def pg_dsn() -> str:
    from ctm.stream.config import pg_dsn as _dsn

    return _dsn()


RULES_DIR = DATA / "rules"
# the same names as jobs/06 and jobs/08 --rules: (criteria rules, trial metadata)
RULE_SETS = {
    "pilot_v2": (RULES_DIR / "pilot_v2" / "criteria_rules.jsonl", RULES_DIR / "pilot_v2" / "trials.json"),
    "full_a_conv3": (RULES_DIR / "full_a" / "criteria_rules.jsonl", RULES_DIR / "full_a" / "trials.json"),
    "full_a_cancer": (RULES_DIR / "full_a" / "criteria_rules_cancer_sample.jsonl",
                      RULES_DIR / "full_a" / "trials_cancer_sample.json"),
}
DEFAULT_RULES = "pilot_v2"


def rule_set(spec: str | None, trials: str | Path | None = None) -> tuple[str, Path, Path]:
    """``(name, rules file, trials file)`` for a named rule set or a path to a criteria JSONL.

    A path without ``trials`` takes ``trials.json`` next to it. The rule set must match the one the
    stream ran with, or the rule text and thresholds of most criteria are empty on the pages.
    """
    spec = spec or DEFAULT_RULES
    if spec in RULE_SETS:
        rules, tr = RULE_SETS[spec]
        name = spec
    else:
        rules = Path(spec)
        if not rules.is_absolute():
            rules = REPO / rules
        if not rules.is_file():
            raise ValueError(f"unknown rule set {spec!r} (names: {', '.join(RULE_SETS)}; or a criteria JSONL path)")
        tr = rules.parent / "trials.json"
        name = rules.parent.name + "/" + rules.name
    if trials is not None:
        tr = Path(trials)
        if not tr.is_absolute():
            tr = REPO / tr
    return name, Path(rules), Path(tr)


@dataclass(frozen=True)
class Settings:
    schema: str = "web_dev"
    events_schema: str = "web_dev"
    host: str = "127.0.0.1"
    port: int = 8893
    data_dir: Path = DATA
    rules: Path = field(default_factory=lambda: RULE_SETS[DEFAULT_RULES][0])
    trials: Path = field(default_factory=lambda: RULE_SETS[DEFAULT_RULES][1])
    rules_name: str = DEFAULT_RULES
    statement_timeout_ms: int = 5000
    # live demo (ctm.api.demo): the event topic the stream of ``schema`` reads (for GET /api/pipeline), and the
    # demo controls (scenarios, sending one record, traces); off by default, and then those routes do not exist
    topic: str | None = None
    demo_controls: bool = False
    demo_dir: Path = DATA / "demo_live"

    def __post_init__(self):
        check_schema(self.schema)
        check_schema(self.events_schema)
        if self.topic is not None and not re.match(r"^[A-Za-z0-9._-]{1,200}$", self.topic):
            raise ValueError(f"bad topic name {self.topic!r}")
        if self.host not in LOOPBACK:
            raise ValueError(f"the web API binds to loopback only (got {self.host!r})")

    @classmethod
    def from_env(cls, **over) -> "Settings":
        """Environment variables, overridden by keyword arguments that are not None.

        ``rule_set="full_a_conv3"`` (or ``CTM_WEB_RULES``) picks a named rule set or a criteria JSONL path;
        explicit ``rules=`` / ``trials=`` paths still win.
        """
        env = {
            "schema": os.getenv("CTM_WEB_SCHEMA"),
            "events_schema": os.getenv("CTM_WEB_EVENTS_SCHEMA"),
            "host": os.getenv("CTM_WEB_HOST"),
            "port": int(os.environ["CTM_WEB_PORT"]) if os.getenv("CTM_WEB_PORT") else None,
            "topic": os.getenv("CTM_WEB_TOPIC") or None,
            "demo_controls": (os.getenv("CTM_WEB_DEMO_CONTROLS", "").strip().lower() in ("1", "true", "yes", "on"))
            or None,
        }
        kw = {k: v for k, v in env.items() if v is not None}
        spec = over.pop("rule_set", None) or os.getenv("CTM_WEB_RULES")
        if spec:
            kw["rules_name"], kw["rules"], kw["trials"] = rule_set(spec, over.pop("trials", None))
        kw.update({k: v for k, v in over.items() if v is not None})
        if over.get("rules") is not None and over.get("rules_name") is None and not spec:
            kw["rules_name"] = Path(over["rules"]).parent.name
        return cls(**kw)
