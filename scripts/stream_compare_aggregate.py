"""Compare a stream run with an offline run that kept no status-change table (e.g. R5 for all patients).

    .venv\\Scripts\\python scripts\\stream_compare_aggregate.py --schema stream_full_all \\
        --reference data\\processed\\replay\\R5_full_a_conv3_all --out data\\processed\\stream\\full_rules\\fullall_compare.json

What it compares (everything the offline run kept):

* engine counters (``metrics.json`` ``engines.ours_burst`` and the counters derived from them, the same set as
  ``scripts/stream_compare.py``) against the summed per-batch counters of the stream;
* the end of the window (``full_rule_set.overall``): tracked pairs by status, candidates by items left (all kinds =
  ``pair_status.blocking``), pending items of candidates by kind, pairs ever tracked, latest requests
  (all / on pairs tracked at the end / on candidates with at most 2 items left);
* per trial: ``trial_status_final.csv`` (eligible / possible / ineligible at the end) and ``trials_detail.csv``
  (pairs ever tracked, candidates by items left, latest requests);
* per month: ``trial_status_counts_monthly.csv`` (pairs by status at the end of each month), rebuilt from the
  stream's status-change rows (+1 for the new status, -1 for the old one, cumulated over months). Pairs dropped
  at death have no status-change row; they are taken out in the month of the patient's death event (event data,
  kind = death). ``per_month_row_clock`` shows the same with ``pair_status.sim_ts`` instead, which is the
  patient's clock when the row was last written and can be later than the death (events after the death in
  the same batch).

It cannot compare individual status-change rows (the offline run did not write them).
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm.stream import compare  # noqa: E402


def _diff(a: dict, b: dict) -> dict:
    keys = sorted(set(a) | set(b), key=str)
    return {str(k): [a.get(k), b.get(k)] for k in keys if (a.get(k) or 0) != (b.get(k) or 0)}


def bucket(n) -> str:
    return "3+" if n is None or n >= 3 else str(int(n))


# month of a time, the window end (2026-11-01T00:00) counting as the last month
MONTH = "to_char(least({}, timestamptz '2026-10-31 23:59:59+00'), 'YYYY-MM')"
STATUSES = ("eligible", "possible", "ineligible")


def monthly_counts(change_rows, drop_rows) -> dict:
    """Pairs by status at the end of each month.

    ``change_rows``: (month, status, +n / -n) from the status changes (new status +1, old status -1);
    ``drop_rows``: (month, status, n) pairs dropped at death in that month with that last status (they leave
    no status-change row). Returns {month: {status: count}}, cumulated over the months in order."""
    delta = defaultdict(Counter)
    for mon, s, d in change_rows:
        delta[mon][s] += int(d)
    for mon, s, n in drop_rows:
        delta[mon][s] -= int(n)
    cum: Counter = Counter()
    out = {}
    for mon in sorted(delta):
        cum.update(delta[mon])
        out[mon] = dict(cum)
    return out


def month_compare(ref_rows, mine: dict) -> dict:
    """Compare with ``trial_status_counts_monthly.csv`` rows (cohort "all"); months the stream lacks are skipped."""
    diffs, compared = [], 0
    for r in ref_rows:
        if r["cohort"] != "all" or r["month"] not in mine:
            continue
        for s in STATUSES:
            compared += 1
            if int(float(r[s])) != mine[r["month"]].get(s, 0):
                diffs.append([r["month"], s, int(float(r[s])), mine[r["month"]].get(s, 0)])
    return {"cells_compared": compared, "different": len(diffs), "cells": diffs}


def death_times(events_dir: Path) -> dict:
    """Patient -> time of the death event (kind = death; the earliest if several) from the event Parquet files."""
    import pyarrow.compute as pc
    import pyarrow.dataset as ds

    t = ds.dataset(str(events_dir), format="parquet", partitioning="hive").to_table(
        columns=["patient_id", "ts"], filter=pc.field("kind") == "death")
    out: dict = {}
    for pid, ts in zip(t.column("patient_id").to_pylist(), t.column("ts").to_pylist()):
        if pid not in out or ts < out[pid]:
            out[pid] = ts
    return out


def main(argv=None) -> int:
    import psycopg

    from ctm.stream.config import pg_dsn

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--schema", required=True)
    ap.add_argument("--reference", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--events", default=str(REPO / "data/processed/events"),
                    help="event Parquet files (death times for the monthly counts); without them the monthly "
                         "counts use pair_status.sim_ts, which can be later than the death")
    a = ap.parse_args(argv)
    ref = Path(a.reference)
    m = json.loads((ref / "metrics.json").read_text(encoding="utf-8"))
    S = a.schema
    rep: dict = {"schema": S, "reference": str(ref)}
    with psycopg.connect(pg_dsn()) as c:
        q = lambda sql, p=(): c.execute(sql, p).fetchall()  # noqa: E731
        # 1. counters
        cnt: Counter = Counter()
        for (cj,) in q(f"select counters from {S}.batch_metrics"):
            for k, v in (cj or {}).items():
                if isinstance(v, (int, float)):
                    cnt[k] += v
        off, st = compare.offline_counters(m), compare.stream_counters(cnt)
        rep["counters"] = {"compared": len(off), "different": _diff(off, {k: st.get(k) for k in off})}
        # 2. end of window
        o = m["full_rule_set"]["overall"]
        status = dict(q(f"select status, count(*) from {S}.pair_status where tracked group by 1"))
        buckets = Counter()
        kinds = Counter()
        for b, bd in q(f"select blocking, breakdown from {S}.pair_status where tracked and status <> 'ineligible'"):
            buckets[bucket(b)] += 1
            kinds.update(bd or {})
        ever = q(f"select count(*) from {S}.pair_status")[0][0]
        lat_all = q(f"select count(*) from {S}.judge_latest")[0][0]
        lat_tracked = q(f"select count(*) from {S}.judge_latest l join {S}.pair_status p on p.patient_id = l.patient_id "
                        f"and p.nct_id = l.nct_id where p.tracked")[0][0]
        lat_le2 = q(f"select count(*) from {S}.judge_latest l join {S}.pair_status p on p.patient_id = l.patient_id "
                    f"and p.nct_id = l.nct_id where p.tracked and p.status <> 'ineligible' and p.blocking <= 2")[0][0]
        mine = {"end_of_window": status, "candidates_by_items_left": dict(buckets),
                "candidate_items_by_kind": dict(kinds), "pairs_ever_tracked": ever,
                "latest_requests": {"all": lat_all, "tracked_end": lat_tracked, "le2_end": lat_le2}}
        theirs = {"end_of_window": o["end_of_window"], "candidates_by_items_left": o["candidates_by_items_left"],
                  "candidate_items_by_kind": o["candidate_items_by_kind"], "pairs_ever_tracked": o["pairs_ever_tracked"],
                  "latest_requests": o["latest_requests"]}
        rep["end_of_window"] = {k: {"offline": theirs[k], "stream": mine[k],
                                    "different": (_diff(theirs[k], mine[k]) if isinstance(theirs[k], dict)
                                                  else ({} if theirs[k] == mine[k] else [theirs[k], mine[k]]))}
                                for k in theirs}
        # 3. per trial
        fin = defaultdict(Counter)
        for nct, s, n in q(f"select nct_id, status, count(*) from {S}.pair_status where tracked group by 1, 2"):
            fin[nct][s] = n
        diffs, n_trials = [], 0
        with open(ref / "trial_status_final.csv", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                n_trials += 1
                for s in ("eligible", "possible", "ineligible"):
                    if int(float(r[s])) != fin[r["nct_id"]].get(s, 0):
                        diffs.append([r["nct_id"], s, int(float(r[s])), fin[r["nct_id"]].get(s, 0)])
        rep["per_trial_final"] = {"trials": n_trials, "cells_compared": 3 * n_trials, "different": len(diffs),
                                  "examples": diffs[:5]}
        ever_t = dict(q(f"select nct_id, count(*) from {S}.pair_status group by 1"))
        items_t = defaultdict(Counter)
        for nct, b, n in q(f"select nct_id, case when blocking >= 3 then '3+' else blocking::text end, count(*) "
                           f"from {S}.pair_status where tracked and status <> 'ineligible' group by 1, 2"):
            items_t[nct][b] = n
        lat_t = defaultdict(Counter)
        for nct, kind, n in q(f"""select l.nct_id,
                 case when p.tracked is not true then 'untracked' when p.status = 'ineligible' then 'ruled_out'
                      when p.blocking <= 2 then 'le2' else 'candidate' end, count(*)
               from {S}.judge_latest l left join {S}.pair_status p on p.patient_id = l.patient_id and p.nct_id = l.nct_id
               group by 1, 2"""):
            lat_t[nct][kind] = n
        d2, cols = [], 0
        with open(ref / "trials_detail.csv", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                nct = r["nct_id"]
                lt = lat_t[nct]
                mine_t = {"pairs_ever": ever_t.get(nct, 0), "items_0": items_t[nct].get("0", 0),
                          "items_1": items_t[nct].get("1", 0), "items_2": items_t[nct].get("2", 0),
                          "items_3+": items_t[nct].get("3+", 0), "latest_all": sum(lt.values()),
                          "latest_tracked_end": lt["le2"] + lt["candidate"] + lt["ruled_out"], "latest_le2_end": lt["le2"]}
                for k, v in mine_t.items():
                    cols += 1
                    if int(float(r[k])) != v:
                        d2.append([nct, k, int(float(r[k])), v])
        rep["per_trial_detail"] = {"cells_compared": cols, "different": len(d2), "examples": d2[:5]}
        # 4. per month, rebuilt from status changes (the window end, 2026-11-01T00:00, counts as the last month)
        rows = q(f"""select {MONTH.format('ts')} m, s, sum(d) from (
                       select ts, to_status s, 1 d from {S}.status_changes where to_status is not null
                       union all
                       select ts, from_status s, -1 d from {S}.status_changes where from_status is not null) x
                     group by 1, 2 order by 1, 2""")
        with open(ref / "trial_status_counts_monthly.csv", encoding="utf-8") as fh:
            ref_rows = [r for r in csv.DictReader(fh)]
        # pairs dropped at death leave no status-change row; they leave the counts in the month of the death
        # event. pair_status.sim_ts is NOT the drop time: it is the patient's clock when the row was last written,
        # later than the death when the same batch also held events after the death (counted, not applied).
        drops_clock = q(f"select {MONTH.format('sim_ts')}, status, count(*) from {S}.pair_status "
                        f"where not tracked group by 1, 2")
        deaths = death_times(Path(a.events)) if a.events and Path(a.events).is_dir() else None
        n_changes = q(f"select count(*) from {S}.status_changes")[0][0]
        if deaths is not None:
            c.execute("CREATE TEMP TABLE _death (patient_id text PRIMARY KEY, ts timestamptz)")
            with c.cursor().copy("COPY _death FROM STDIN") as cp:
                for pid, t in deaths.items():
                    cp.write_row((pid, t))
            drops_death = q(f"select {MONTH.format('d.ts')}, p.status, count(*) from {S}.pair_status p "
                            f"join _death d using (patient_id) where not p.tracked group by 1, 2")
            missing = q(f"select count(*) from {S}.pair_status p left join _death d using (patient_id) "
                        f"where not p.tracked and d.ts is null")[0][0]
            rep["per_month"] = {**month_compare(ref_rows, monthly_counts(rows, drops_death)),
                                "drop_month": "death event (events with kind = death)",
                                "dropped_pairs_without_death_event": missing, "status_change_rows": n_changes}
        rep["per_month_row_clock"] = {**month_compare(ref_rows, monthly_counts(rows, drops_clock)),
                                      "drop_month": "pair_status.sim_ts (the patient's clock when the row was written)"}
        if deaths is None:  # no event data here: only the approximate placement
            rep["per_month"] = {**rep["per_month_row_clock"], "status_change_rows": n_changes}
    ok = (not rep["counters"]["different"] and all(not v["different"] for v in rep["end_of_window"].values())
          and not rep["per_trial_final"]["different"] and not rep["per_trial_detail"]["different"])
    rep["identical_on_everything_compared"] = ok and not rep["per_month"]["different"]
    pm, pc_ = rep["per_month"], rep["per_month_row_clock"]
    rep["per_month_summary"] = (f"{pm['cells_compared'] - pm['different']} of {pm['cells_compared']} monthly cells "
                                f"identical with {pm['drop_month']}; {pc_['different']} cells differ with the row's "
                                f"clock (pair_status.sim_ts)")
    print(rep["per_month_summary"])
    Path(a.out).write_text(json.dumps(rep, indent=1, default=str), encoding="utf-8")
    print(json.dumps(rep, indent=1, default=str)[:6000])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
