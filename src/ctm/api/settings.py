"""Settings of the web API (environment variables, with command-line overrides in jobs/12_serve.py).

| variable                 | default     | meaning                                                        |
|--------------------------|-------------|----------------------------------------------------------------|
| ``CTM_WEB_SCHEMA``       | ``web_dev`` | schema with the stream's tables (``stream``, ``stream_demo``…) |
| ``CTM_WEB_EVENTS_SCHEMA``| ``web_dev`` | schema with the ``events`` table (``scripts/web_load_events``) |
| ``CTM_WEB_HOST``         | 127.0.0.1   | bind address (only loopback is accepted)                        |
| ``CTM_WEB_PORT``         | 8893        |                                                                |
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


@dataclass(frozen=True)
class Settings:
    schema: str = "web_dev"
    events_schema: str = "web_dev"
    host: str = "127.0.0.1"
    port: int = 8893
    data_dir: Path = DATA
    rules: Path = field(default_factory=lambda: DATA / "rules" / "pilot_v2" / "criteria_rules.jsonl")
    trials: Path = field(default_factory=lambda: DATA / "rules" / "pilot_v2" / "trials.json")
    statement_timeout_ms: int = 5000

    def __post_init__(self):
        check_schema(self.schema)
        check_schema(self.events_schema)
        if self.host not in LOOPBACK:
            raise ValueError(f"the web API binds to loopback only (got {self.host!r})")

    @classmethod
    def from_env(cls, **over) -> "Settings":
        env = {
            "schema": os.getenv("CTM_WEB_SCHEMA"),
            "events_schema": os.getenv("CTM_WEB_EVENTS_SCHEMA"),
            "host": os.getenv("CTM_WEB_HOST"),
            "port": int(os.environ["CTM_WEB_PORT"]) if os.getenv("CTM_WEB_PORT") else None,
        }
        kw = {k: v for k, v in env.items() if v is not None}
        kw.update({k: v for k, v in over.items() if v is not None})
        return cls(**kw)
