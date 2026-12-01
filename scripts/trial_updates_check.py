"""Checks of the trial update consumer (jobs/13): correctness against a from-scratch evaluation, and
idempotence / replacement through table digests. Host side; run it under the memory cap.

    # consumer pairs = the same trial versions evaluated from scratch (same patients, same as_of)
    .venv\\Scripts\\python.exe scripts\\run_capped.py --max-gb 6 -- .venv\\Scripts\\python.exe ^
        scripts\\trial_updates_check.py compare --schema stream_trialupd --days 2026-11-23 2026-11-24 --sample 1000

    # digest of the consumer's tables (compare before / after a replay)
    .venv\\Scripts\\python.exe scripts\\trial_updates_check.py digest --schema stream_trialupd

    # constructed later versions of a few real in-scope trials (edited criteria and limits), for the
    # replacement check; they are labelled as edits in their "source"
    .venv\\Scripts\\python.exe scripts\\trial_updates_check.py make-edits --days 2026-11-24 --n 3 ^
        --out data\\processed\\stream\\trial_updates\\edits.jsonl

``compare`` takes the message sources in the order they were produced (``--days`` then ``--extra``); the
last message of each trial is the version the consumer must hold.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import sys
import time
from collections import Counter
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))
sys.path.insert(0, str(REPO / "jobs"))

from ctm.stream.config import EVENTS_DIR, MANIFEST, PATIENTS_DIR, WINDOW_END, WINDOW_START, pg_dsn, repo_path  # noqa: E402

OUT = REPO / "data" / "processed" / "stream" / "trial_updates"
FIELDS = ("status", "blocking", "failed", "pending", "to_confirm", "opaque_pending", "unconverted")


def job13():
    import importlib.util

    spec = importlib.util.spec_from_file_location("job13", REPO / "jobs" / "13_trial_updates.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def peak_mb() -> float | None:
    try:
        import psutil

        mi = psutil.Process().memory_info()
        return round(getattr(mi, "peak_wset", mi.rss) / 2**20, 1)
    except Exception:  # noqa: BLE001
        return None


def cmd_compare(a) -> int:
    from ctm.replay.rulesets import load_code_sets
    from ctm.replay.source import load_patients, sample_patients
    from ctm.trialupd import store
    from ctm.trialupd.estimate import latest_messages
    from ctm.trialupd.reference import reference_pairs

    t0 = time.time()
    j = job13()
    res = j.resolver()
    files = j.day_files(a.days) if a.days else []
    last = latest_messages(files, a.extra or [])
    expect, bundles = {}, []
    for nct, m in sorted(last.items()):
        v = res.resolve(m)
        if v.in_scope:
            expect[nct] = v.hash
            bundles.append(v.to_bundle())
        elif res.in_base(nct):
            expect[nct] = None
    conn = store.connect(pg_dsn(), a.schema)
    with conn.cursor() as cur:
        cur.execute("SELECT nct_id, version, in_scope FROM trial_versions")
        db_versions = {n: (v if s else None) for n, v, s in cur.fetchall()}
        cur.execute("SELECT count(*) FROM pair_status")
        n_db = cur.fetchone()[0]
    ver_diff = sorted(n for n in set(expect) | set(db_versions) if expect.get(n, "absent") != db_versions.get(n, "absent"))
    print(f"[compare] {len(last)} trials in the sources, {len(bundles)} in scope; versions differing: {len(ver_diff)}; "
          f"pair_status rows {n_db}")
    pats = load_patients(repo_path(PATIENTS_DIR))
    if a.sample:
        pats = sample_patients(pats, a.sample, a.seed)
    cs = load_code_sets(repo_path(MANIFEST))
    ref = {}
    t1 = time.time()
    for r in reference_pairs(bundles, pats, repo_path(EVENTS_DIR), cs, a.as_of, (WINDOW_START, WINDOW_END),
                             chunk=a.chunk):
        ref[(r["nct_id"], r["patient_id"])] = (r["version"],) + tuple(r[k] for k in FIELDS)
    ref_s = time.time() - t1
    db = {}
    with conn.cursor() as cur:
        cur.execute(f"SELECT nct_id, patient_id, version, {', '.join(FIELDS)} FROM pair_status")
        for row in cur:
            db[(row[0], row[1])] = tuple(row[2:])
    only_ref = sorted(set(ref) - set(db))
    only_db = sorted(set(db) - set(ref))
    diff = sorted(k for k in set(ref) & set(db) if ref[k] != db[k])
    by_status = Counter(v[1] for v in ref.values())
    out = {"schema": a.schema, "sources": [f.name for f in files] + list(a.extra or []), "as_of": a.as_of,
           "patients": len(pats), "trials_in_sources": len(last), "versions_in_scope": len(bundles),
           "trial_versions_differing": len(ver_diff), "version_diff_examples": ver_diff[:10],
           "pairs_reference": len(ref), "pairs_consumer": len(db), "only_in_reference": len(only_ref),
           "only_in_consumer": len(only_db), "value_differences": len(diff),
           "examples": [list(k) for k in (only_ref[:5] + only_db[:5] + diff[:5])],
           "reference_by_status": dict(by_status),
           "reference_s": round(ref_s, 1), "total_s": round(time.time() - t0, 1), "peak_mb": peak_mb(),
           "equal": not (ver_diff or only_ref or only_db or diff)}
    p = OUT / (a.out or f"{a.schema}_compare.json")
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(out, indent=1))
    print(json.dumps(out, indent=1))
    return 0 if out["equal"] else 1


DIGEST = {
    "trial_versions": ("SELECT nct_id, version, in_scope, reason, n_criteria, n_base, n_cache, n_unconverted, n_pairs,"
                       " batch_id FROM trial_versions ORDER BY nct_id"),
    "trial_criteria": "SELECT nct_id, criterion_id, version, source, record::text FROM trial_criteria ORDER BY 1, 2",
    "pair_status": ("SELECT patient_id, nct_id, version, status, blocking, failed, pending, to_confirm, opaque_pending,"
                    " unconverted, batch_id FROM pair_status ORDER BY 1, 2"),
    "pair_changes": "SELECT * FROM pair_changes ORDER BY batch_id, nct_id, patient_id",
}


def digests(schema: str) -> dict:
    from ctm.trialupd import store

    conn = store.connect(pg_dsn(), schema)
    out = {}
    with conn.cursor() as cur:
        for name, sql in DIGEST.items():
            h = hashlib.md5()
            n = 0
            cur.execute(sql)
            for row in cur:
                h.update(repr(row).encode())
                n += 1
            out[name] = {"rows": n, "md5": h.hexdigest()}
        cur.execute("SELECT outcome, count(*) FROM update_log GROUP BY 1 ORDER BY 1")
        out["update_log_outcomes"] = dict(cur.fetchall())
        cur.execute("SELECT count(*), max(batch_id) FROM tu_batches")
        out["batches"], out["last_batch"] = cur.fetchone()
    conn.close()
    return out


def cmd_digest(a) -> int:
    d = digests(a.schema)
    if a.out:
        p = OUT / a.out
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(d, indent=1))
    print(json.dumps(d, indent=1))
    return 0


def cmd_make_edits(a) -> int:
    """Later versions of real in-scope trials: a new first inclusion (shifts the inclusion ids, so the other
    inclusions are taken from the conversion cache), the last inclusion removed, a new last exclusion, and the
    maximum age lowered to 70 years where it was higher. The two new texts have no conversion."""
    from ctm.trialupd.estimate import latest_messages

    j = job13()
    res = j.resolver()
    last = latest_messages(j.day_files(a.days))
    picked = []
    for nct, m in sorted(last.items()):
        v = res.resolve(m)
        if v.in_scope and len(v.criteria) >= 6 and m["study"].get("eligibility_text"):
            picked.append(m)
        if len(picked) == a.n:
            break
    out = []
    for m in picked:
        e = copy.deepcopy(m)
        s = e["study"]
        txt = s["eligibility_text"]
        lines = txt.split("\n")
        # drop the last inclusion bullet before the exclusion heading, if any
        exc_at = next((i for i, ln in enumerate(lines) if "exclusion" in ln.lower()), None)
        if exc_at:
            for i in range(exc_at - 1, 0, -1):
                if lines[i].strip().startswith(("*", "-")) or lines[i].strip()[:2].rstrip(".").isdigit():
                    del lines[i]
                    exc_at -= 1
                    break
        first = next((i for i, ln in enumerate(lines) if ln.strip().startswith(("*", "-"))), None)
        if first is not None:
            lines.insert(first, "* Able to attend all study visits in person for twelve months (edited version)")
        lines.append("* Participation in any other interventional study within the last 45 days (edited version)")
        s["eligibility_text"] = "\n".join(lines)
        if s.get("max_age_years") is None or s["max_age_years"] > 70:
            s["max_age_raw"], s["max_age_years"] = "70 Years", 70.0
        e["source"] = "edit:" + m["source"]
        e["ts"] = e["ts"][:10] + "T12:00:00Z"
        out.append(e)
    p = Path(a.out)
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("w", encoding="utf-8") as fh:
        for e in out:
            fh.write(json.dumps(e, ensure_ascii=False) + "\n")
    for e in out:
        v = res.resolve(e)
        print(f"{e['nct_id']}: {v.counts}, hash {v.hash}")
    return 0


def host_snapshot(patients, as_of, chunk: int, focus) -> list[dict]:
    """Snapshot rows built on the host the way the Spark job builds them (events grouped per patient, then
    ``build_state``); one chunk of patients' events in memory at a time."""
    from collections import defaultdict

    from ctm.replay.source import iter_events
    from ctm.trialupd.match import build_state, snapshot_row

    rows = []
    for i in range(0, len(patients), chunk):
        part = patients[i:i + chunk]
        ids = [p["patient_id"] for p in part]
        evs = defaultdict(list)
        for phase in ("history", "replay"):
            for _, rs in iter_events(repo_path(EVENTS_DIR), phase, ids):
                for e in rs:
                    evs[e["patient_id"]].append(e)
        for p in part:
            rows.append(snapshot_row(build_state(p, evs.pop(p["patient_id"], []), as_of), focus))
        del evs
        print(f"[local] snapshot {i + len(part)} / {len(patients)} patients", flush=True)
    return rows


def cmd_local(a) -> int:
    """The consumer's batch logic on the host (in-memory store, no Kafka / Spark / PostgreSQL), fed the real
    update days and the edits in this order: days, edits, last day again, last day again. Checks: pairs equal a
    from-scratch evaluation after the edits and at the end; the second replay of the last day changes nothing."""
    from ctm.replay.rulesets import load_code_sets
    from ctm.replay.source import load_patients, sample_patients
    from ctm.trialupd.consumer import Consumer
    from ctm.trialupd.estimate import latest_messages
    from ctm.trialupd.match import TrialEvaluator, unpack_state
    from ctm.trialupd.reference import reference_pairs
    from ctm.trialupd.resolve import load_jsonl
    from ctm.trialupd.store import MemoryStore
    from ctm.trialupd.study import read_update_day

    t0 = time.time()
    j = job13()
    res = j.resolver()
    files = j.day_files(a.days)
    cs = load_code_sets(repo_path(MANIFEST))
    focus = frozenset().union(*cs.values())
    pats = load_patients(repo_path(PATIENTS_DIR))
    if a.sample:
        pats = sample_patients(pats, a.sample, a.seed)
    t1 = time.time()
    snap = host_snapshot(pats, a.as_of, a.chunk, focus)
    snap_s = time.time() - t1
    timing = []

    def evaluate(bundles):
        s = time.perf_counter()
        ev = TrialEvaluator(bundles, cs, a.as_of, (WINDOW_START, WINDOW_END))
        out = list(ev.evaluate_rows(snap, lambda r: unpack_state(r["state"])))
        timing.append({"versions": len(bundles), "s": round(time.perf_counter() - s, 2), "pairs": len(out)})
        return out

    db = MemoryStore()
    c = Consumer(res, evaluate, db, as_of=a.as_of, log=print)
    offsets = [0, 0, 0, 0]

    def rows(msgs):
        out = []
        for m in msgs:
            p = sum(map(ord, m["nct_id"])) % 4
            out.append({"value": json.dumps(m), "partition": p, "offset": offsets[p],
                        "kafka_ts": int(time.time() * 1000)})
            offsets[p] += 1
        return out

    def state():
        return (json.dumps(sorted((k, sorted(v.items())) for k, v in db.pairs.items()), default=str),
                json.dumps(sorted(db.versions), default=str), len(db.changes))

    def compare(sources_files, extra, label):
        last = latest_messages(sources_files, extra)
        bundles, expect = [], {}
        for nct, m in sorted(last.items()):
            v = res.resolve(m)
            if v.in_scope:
                bundles.append(v.to_bundle())
                expect[nct] = v.hash
        got_v = {n: v["version"] for n, v in db.versions.items() if v["in_scope"]}
        ref = {(r["nct_id"], r["patient_id"]): (r["version"],) + tuple(r[k] for k in FIELDS)
               for r in reference_pairs(bundles, pats, repo_path(EVENTS_DIR), cs, a.as_of,
                                        (WINDOW_START, WINDOW_END), chunk=a.chunk)}
        got = {(r["nct_id"], r["patient_id"]): (r["version"],) + tuple(r[k] for k in FIELDS)
               for r in db.pairs.values()}
        diff = sorted(k for k in set(ref) | set(got) if ref.get(k) != got.get(k))
        return {"label": label, "versions_in_scope": len(bundles), "versions_equal": expect == got_v,
                "pairs_reference": len(ref), "pairs_consumer": len(got), "differences": len(diff),
                "examples": [list(k) for k in diff[:5]], "reference_by_status": dict(Counter(v[1] for v in ref.values()))}

    batches, checks = [], []
    b = 0
    for f in files:
        batches.append(c.process(b, rows(list(read_update_day(f)))))
        b += 1
    edits = list(load_jsonl(a.edits)) if a.edits else []
    if edits:
        batches.append(c.process(b, rows(edits)))
        b += 1
        checks.append(compare(files, [a.edits], "after the edits"))
    batches.append(c.process(b, rows(list(read_update_day(files[-1])))))   # edited trials go back
    b += 1
    s1 = state()
    batches.append(c.process(b, rows(list(read_update_day(files[-1])))))   # the same day once more
    b += 1
    s2 = state()
    batches.append(c.process(b - 1, rows(list(read_update_day(files[-1])))))  # the same batch id again
    s3 = state()
    checks.append(compare(files + [files[-1]], [], "at the end"))
    changes = Counter(x["change"] for x in db.changes.values())
    out = {"mode": "host, in-memory store (no Kafka, Spark or PostgreSQL)", "days": [f.name for f in files],
           "edits": len(edits), "patients": len(pats), "as_of": a.as_of, "snapshot_s": round(snap_s, 1),
           "batches": [{k: x.get(k) for k in ("batch_id", "skipped", "messages", "versions_evaluated", "eval_ms",
                                               "trials_applied", "pairs_written", "pair_changes", "info")}
                       for x in batches],
           "evaluations": timing,
           "replay_of_same_messages_changed_nothing": s1 == s2,
           "rerun_of_committed_batch_changed_nothing": s2 == s3,
           "pair_changes_total": dict(changes), "checks": checks,
           "equal": all(x["differences"] == 0 and x["versions_equal"] for x in checks) and s1 == s2 == s3,
           "total_s": round(time.time() - t0, 1), "peak_mb": peak_mb()}
    p = OUT / (a.out or f"local_{a.sample or 'all'}.json")
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(out, indent=1, default=str))
    print(json.dumps({k: v for k, v in out.items() if k != "batches"}, indent=1, default=str))
    return 0 if out["equal"] else 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("compare")
    p.add_argument("--schema", required=True)
    p.add_argument("--days", nargs="*", default=[])
    p.add_argument("--extra", nargs="*", default=[])
    p.add_argument("--sample", type=int, default=1000, help="0 = every patient")
    p.add_argument("--seed", type=int, default=6893)
    p.add_argument("--as-of", default=WINDOW_END)
    p.add_argument("--chunk", type=int, default=2000)
    p.add_argument("--out", default=None)
    p = sub.add_parser("digest")
    p.add_argument("--schema", required=True)
    p.add_argument("--out", default=None)
    p = sub.add_parser("make-edits")
    p.add_argument("--days", nargs="+", required=True)
    p.add_argument("--n", type=int, default=3)
    p.add_argument("--out", required=True)
    p = sub.add_parser("local", help="the consumer's batch logic on the host, in-memory store")
    p.add_argument("--days", nargs="+", required=True)
    p.add_argument("--edits", default=None)
    p.add_argument("--sample", type=int, default=1000, help="0 = every patient")
    p.add_argument("--seed", type=int, default=6893)
    p.add_argument("--as-of", default=WINDOW_END)
    p.add_argument("--chunk", type=int, default=2000)
    p.add_argument("--out", default=None)
    a = ap.parse_args(argv)
    return {"compare": cmd_compare, "digest": cmd_digest, "make-edits": cmd_make_edits, "local": cmd_local}[a.cmd](a)


if __name__ == "__main__":
    raise SystemExit(main())
