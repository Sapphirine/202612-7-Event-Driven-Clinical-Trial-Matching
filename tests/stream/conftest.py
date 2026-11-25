"""Fixtures for the streaming tests: the synthetic replay dataset of tests/replay and helpers.

Nothing here needs Kafka, Spark or PostgreSQL.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

from ctm.replay.partition import ReplayConfig

_REPLAY_CONFTEST = Path(__file__).resolve().parents[1] / "replay" / "conftest.py"


def _load_replay_conftest():
    spec = importlib.util.spec_from_file_location("_ctm_replay_conftest", _REPLAY_CONFTEST)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


replay_fx = _load_replay_conftest()


@pytest.fixture(scope="session")
def stream_dataset(tmp_path_factory) -> Path:
    return replay_fx.write_dataset(tmp_path_factory.mktemp("stream_ds"), n=24, seed=11)


@pytest.fixture
def stream_cfg(stream_dataset):
    def mk(**kw) -> ReplayConfig:
        base = dict(events_dir=str(stream_dataset / "events"), rules=str(replay_fx.RULES),
                    trials=str(replay_fx.TRIALS), manifest=str(stream_dataset / "events" / "_MANIFEST.json"),
                    checkpoint_months=6, consistency_fraction=0.0, record_status_changes=True,
                    gate="now", lazy_text=True, untrack_at_death=True)
        base.update(kw)
        return ReplayConfig(**base)
    return mk
