"""Reference data read from ``data/processed`` (loaded once, kept in memory).

* converted rules of the pilot (``rules/pilot_v2/criteria_rules.jsonl``): expression, the
  converter's reason, missing concepts, opaque parts;
* trial metadata (``rules/pilot_v2/trials.json``);
* patient demographics not in the stream tables (race, ethnicity) from ``patients/``;
* registry statistics (``stats/``), the conversion pilot's statistics, the offline replay of
  all 22,901 patients (``replay/R4_pilot_v2_now_untrack_cascade``) and streaming throughput
  (``stream/perf``).

Everything is optional: a missing file gives an empty section, never an error.
"""

from __future__ import annotations

import csv
import json
import threading
from functools import cached_property
from pathlib import Path
from typing import Any

from ctm.api.present import plain_text, render_expr

R4_RUN = "replay/R4_pilot_v2_now_untrack_cascade"


def _read_json(p: Path) -> Any:
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _read_csv(p: Path) -> list[dict]:
    try:
        with p.open(encoding="utf-8", newline="") as fh:
            rows = list(csv.DictReader(fh))
    except OSError:
        return []
    out = []
    for r in rows:
        d = {}
        for k, v in r.items():
            try:
                d[k] = int(v)
            except (TypeError, ValueError):
                try:
                    d[k] = float(v)
                except (TypeError, ValueError):
                    d[k] = v
        out.append(d)
    return out


class Reference:
    def __init__(self, data_dir: Path, rules: Path, trials: Path):
        self.data_dir = Path(data_dir)
        self.rules_path = Path(rules)
        self.trials_path = Path(trials)
        self._lock = threading.Lock()

    # ------------------------------------------------------------------ rules and trials

    @cached_property
    def rules(self) -> dict[str, dict]:
        out: dict[str, dict] = {}
        try:
            fh = self.rules_path.open(encoding="utf-8")
        except OSError:
            return out
        with fh:
            for line in fh:
                if not line.strip():
                    continue
                r = json.loads(line)
                meta = r.get("meta") or {}
                out[r["criterion_id"]] = {
                    "criterion_id": r["criterion_id"],
                    "status": r.get("status"),
                    "text": plain_text(r.get("text")),
                    "expr": r.get("expr"),
                    "rule_text": render_expr(r.get("expr")),
                    "reason": meta.get("reason"),
                    "missing_concepts": meta.get("missing_concepts") or [],
                    "opaque": meta.get("opaque") or [],
                    "fallback": bool(meta.get("fallback")),
                    "model": meta.get("model"),
                    "text_depends_on_n": len(r.get("text_depends_on") or []),
                }
        return out

    @cached_property
    def trials(self) -> dict[str, dict]:
        raw = _read_json(self.trials_path) or []
        if isinstance(raw, dict):
            raw = raw.get("trials", list(raw.values()))
        return {t["nct_id"]: _plain_trial(t) for t in raw if isinstance(t, dict) and "nct_id" in t}

    @cached_property
    def demographics(self) -> dict[str, dict]:
        """patient_id -> {race, ethnicity} (all 22,901 patients; small)."""
        try:
            import pyarrow.parquet as pq

            t = pq.read_table(str(self.data_dir / "patients"), columns=["patient_id", "race", "ethnicity"])
        except Exception:
            return {}
        ids, race, eth = (t[c].to_pylist() for c in ("patient_id", "race", "ethnicity"))
        return {i: {"race": r, "ethnicity": e} for i, r, e in zip(ids, race, eth)}

    # ------------------------------------------------------------------ registry and runs

    @cached_property
    def registry(self) -> dict:
        s = self.data_dir / "stats"
        st = _read_json(s / "job03_stats.json") or {}
        ingest = _read_json(s / "job01_ingest.json") or {}
        pilot = _read_json(self.rules_path.parent / "stats.json") or {}
        top = _read_csv(s / "top50_criteria.csv")[:15]
        for r in top:
            r.pop("text_hash", None)
        return {
            "totals": {
                "trials": ingest.get("records_out"),
                "criteria_rows": st.get("criteria_rows"),
                "distinct_texts": _dig(st, "dedup", "distinct_text_hash"),
                "trials_with_rows": _dig(st, "per_study", "studies_with_rows"),
                "mean_criteria_per_trial": _dig(st, "per_study", "mean"),
                "share_inclusion": _ratio(_dig(st, "rows_by_polarity", "inclusion"), st.get("criteria_rows")),
                "share_exclusion": _ratio(_dig(st, "rows_by_polarity", "exclusion"), st.get("criteria_rows")),
                "spark_wall_s": st.get("wall_time_s"),
            },
            "age_by_year": _read_csv(s / "age_upper_limit_by_year.csv"),
            "age_by_year_adult": _read_csv(s / "age_upper_limit_by_year_adult_trials.csv"),
            "age_by_disease_period": _read_csv(s / "age_upper_limit_by_disease_period_adult_trials.csv"),
            "focus_recruiting": _read_csv(s / "focus_subsets_recruiting.csv"),
            "top_criteria": top,
            "pilot": {
                "status_rows": pilot.get("status_pilot_rows"),
                "status_by_disease_rows": pilot.get("status_by_disease_rows"),
                "missing_concepts_top": (pilot.get("missing_concepts_top30_pilot_only") or [])[:12],
                "text_reason_kinds": (pilot.get("text_reason_kinds") or [])[:10],
                "trials": pilot.get("trials"),
            },
        }

    @cached_property
    def population(self) -> dict:
        """The offline replay of all 22,901 patients (rule set pilot_v2, R4 configuration)."""
        d = self.data_dir / R4_RUN
        m = _read_json(d / "metrics.json") or {}
        months = [r for r in _read_csv(d / "trial_status_counts_monthly.csv") if r.get("cohort") == "all"]
        elig = _dig(m, "eligibility", "all") or {}
        return {
            "run": m.get("run_name"),
            "patients": _dig(m, "gate", "all", "patients"),
            "replay_events": _dig(m, "throughput", "replay_events"),
            "candidates": elig.get("candidates"),
            "ruled_out": elig.get("ruled_out"),
            "candidates_by_items_left": elig.get("candidates_by_items_left"),
            "monthly": [{"month": r["month"], "candidates": r.get("candidates"),
                         "candidates_0": r.get("eligible"), "ruled_out": r.get("ineligible")} for r in months],
        }

    @cached_property
    def stream_perf(self) -> dict:
        p = self.data_dir / "stream" / "perf"
        full = _read_json(p / "full_all_l16_sp24_v3.json") or {}
        paced = _read_json(p / "paced_y3.json") or {}
        return {
            "full": {k: _dig(full, "summary", k) for k in ("events", "wall_s", "events_per_s", "batches")},
            "paced": {**{k: _dig(paced, "summary", k) for k in ("events", "batches", "events_per_s")},
                      "batch_ms": _dig(paced, "summary", "batch_ms"),
                      "latency_ms": _dig(paced, "summary", "latency_ms")},
        }


def _plain_trial(t: dict) -> dict:
    """Trial metadata with registry entities decoded in the title and condition names."""
    out = dict(t)
    out["title"] = plain_text(t.get("title"))
    if isinstance(t.get("conditions"), list):
        out["conditions"] = [plain_text(c) for c in t["conditions"]]
    return out


def _dig(d: Any, *keys) -> Any:
    for k in keys:
        if not isinstance(d, dict) or k not in d:
            return None
        d = d[k]
    return d


def _ratio(a, b):
    return round(a / b, 4) if a and b else None
