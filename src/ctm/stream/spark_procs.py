"""The two ``StatefulProcessor`` variants (pandas API and Row API) around :class:`KeyProcessor`.

Both do the same thing per patient key; they differ only in how Spark hands rows to Python:

* ``pandas``: ``transformWithStateInPandas`` - input and output are pandas DataFrames
  (one DataFrame per key and call here, since a key has few rows);
* ``row`` (default): ``transformWithState`` (PySpark >= 4.1) - input and output are ``Row`` objects; no
  pandas DataFrame is built per key, which is cheaper for small groups.

State: one ``ValueState`` per key with ``blob, timer_ms, pend, digests`` (``processor.STATE_DDL``).
Timer: at most one event-time timer per key (the envelope remembers which one is registered).
Timing counters added to the key's stat row: ``state_rpc_us`` (ValueState get/update and timer calls,
i.e. the socket round trips to the JVM state server) and ``codec_us`` (JSON (de)serialisation of the blob).
"""

from __future__ import annotations

import json
import time

from .messages import decode
from .processor import OUTPUT_COLUMNS, STATE_DDL, Envelope, KeyProcessor, build_context


def _cfg_from_dict(d: dict):
    from .config import EngineConfig, ProcessorConfig

    d = dict(d)
    d["engine"] = EngineConfig(**d["engine"])
    return ProcessorConfig(**d)


class _Core:
    """Shared state handling of both variants."""

    def _init(self, handle, cfg_d: dict) -> None:
        self.h = handle
        self.state = handle.getValueState("patient", STATE_DDL)
        cfg = _cfg_from_dict(cfg_d)
        self.level = cfg.compress_level
        self.core = KeyProcessor(cfg, build_context(cfg))

    def _load(self):
        t0 = time.perf_counter()
        v = self.state.get()  # None when the key has no state yet
        t1 = time.perf_counter()
        env = Envelope.unpack(v) if v is not None else None
        t2 = time.perf_counter()
        return env, int((t1 - t0) * 1e6), int((t2 - t1) * 1e6)

    def _save(self, old, res):
        t0 = time.perf_counter()
        packed = res.env.pack(self.level) if res.env is not None else None
        t1 = time.perf_counter()
        if packed is not None:
            self.state.update(packed)
        old_t = old.timer_ms if old is not None else None
        if old_t != res.timer_ms:
            if old_t is not None:
                self.h.deleteTimer(old_t)
            if res.timer_ms is not None:
                self.h.registerTimer(res.timer_ms)
        t2 = time.perf_counter()
        return int((t2 - t1) * 1e6), int((t1 - t0) * 1e6)

    @staticmethod
    def _add_timing(rows: list[dict], rpc_us: int, codec_us: int) -> list[dict]:
        if rows and rows[-1]["kind"] == "stat":
            p = json.loads(rows[-1]["payload"])
            p["c"]["state_rpc_us"] = p["c"].get("state_rpc_us", 0) + rpc_us
            p["c"]["codec_us"] = p["c"].get("codec_us", 0) + codec_us
            rows[-1]["payload"] = json.dumps(p, separators=(",", ":"))
        return rows

    def _input(self, pid: str, events: list[dict], wm: int) -> list[dict]:
        env, r1, c1 = self._load()
        res = self.core.on_input(pid, env, events, wm)
        r2, c2 = self._save(env, res)
        return self._add_timing(res.rows, r1 + r2, c1 + c2)

    def _timer(self, pid: str, expiry: int, wm: int) -> list[dict]:
        env, r1, c1 = self._load()
        if env is not None and env.timer_ms == expiry:
            env.timer_ms = None  # Spark removes the expired timer itself
        res = self.core.on_timer(pid, env, wm)
        r2, c2 = self._save(env, res)
        return self._add_timing(res.rows, r1 + r2, c1 + c2)

    def _initial(self, blob, timer_ms, digests) -> None:
        timer = None if timer_ms is None or int(timer_ms) < 0 else int(timer_ms)
        self.state.update((bytes(blob), -1 if timer is None else timer, "", digests or "{}"))
        if timer is not None:
            self.h.registerTimer(timer)


def pandas_processor_class():
    import pandas as pd
    from pyspark.sql.streaming import StatefulProcessor

    class MatchProcessorPandas(StatefulProcessor, _Core):
        def __init__(self, cfg: dict):
            self.cfg_d = cfg

        def init(self, handle) -> None:
            self._init(handle, self.cfg_d)

        @staticmethod
        def _frame(rows):
            return pd.DataFrame([{k: r.get(k) for k in OUTPUT_COLUMNS} for r in rows], columns=list(OUTPUT_COLUMNS))

        def handleInputRows(self, key, rows, timerValues):
            events = []
            for pdf in rows:
                for v, kt, off in zip(pdf["value"], pdf["kafka_ts"], pdf["offset"]):
                    e = decode(v)
                    e["_kts"] = int(kt)
                    e["_off"] = int(off)
                    events.append(e)
            yield self._frame(self._input(key[0], events, timerValues.getCurrentWatermarkInMs()))

        def handleExpiredTimer(self, key, timerValues, expiredTimerInfo):
            yield self._frame(self._timer(key[0], expiredTimerInfo.getExpiryTimeInMs(),
                                          timerValues.getCurrentWatermarkInMs()))

        def handleInitialState(self, key, initialState, timerValues) -> None:
            r = initialState.iloc[0]
            self._initial(r["blob"], r["timer_ms"], r["digests"])

        def close(self) -> None:
            pass

    return MatchProcessorPandas


def row_processor_class():
    from pyspark.sql import Row
    from pyspark.sql.streaming import StatefulProcessor

    OutRow = Row(*OUTPUT_COLUMNS)

    class MatchProcessorRow(StatefulProcessor, _Core):
        def __init__(self, cfg: dict):
            self.cfg_d = cfg

        def init(self, handle) -> None:
            self._init(handle, self.cfg_d)

        @staticmethod
        def _rows(rows):
            for r in rows:
                yield OutRow(*[r.get(k) for k in OUTPUT_COLUMNS])

        def handleInputRows(self, key, rows, timerValues):
            events = []
            for r in rows:
                e = decode(r["value"])
                e["_kts"] = int(r["kafka_ts"])
                e["_off"] = int(r["offset"])
                events.append(e)
            yield from self._rows(self._input(key[0], events, timerValues.getCurrentWatermarkInMs()))

        def handleExpiredTimer(self, key, timerValues, expiredTimerInfo):
            yield from self._rows(self._timer(key[0], expiredTimerInfo.getExpiryTimeInMs(),
                                              timerValues.getCurrentWatermarkInMs()))

        def handleInitialState(self, key, initialState, timerValues) -> None:
            self._initial(initialState["blob"], initialState["timer_ms"], initialState["digests"])

        def close(self) -> None:
            pass

    return MatchProcessorRow
