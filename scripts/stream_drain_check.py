"""Batch drain on the full-rule-set stream (stub batch judge), checked against the offline replay.

Needs a finished `scripts/stream_full_rules.py run` (schema stream_full_1000, run full1000, topic
patient-events-full; the end-of-window tick processed). Then::

    .venv\\Scripts\\python scripts\\stream_drain_check.py

1. the split at the end of the window (ruled out / candidates by items left), before;
2. the stream runs continuously on the same checkpoint (it applies view requests and answers);
3. dry run of the drain (what would be sent);
4. drain with the stub batch judge, killed by a test hook after chunk 2 was answered and before it was
   delivered; resumed (chunk 2 is delivered without a new judge call); a second pass answers the requests the
   stub left without an answer and the new ones the answers caused;
5. the stream stops when idle; the split after;
6. the answers the stream applied (judge_answers) are exported as a schedule and fed to the offline replay
   (jobs/06 --judge schedule, same 1,000 patients, full_a_conv3); scripts/stream_compare.py compares.

Report: data/processed/stream/full_rules/<name>_drain.json
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))
sys.path.insert(0, str(REPO / "scripts"))
PY = sys.executable
OUT = REPO / "data/processed/stream/full_rules"

from stream_async import Proc, export_schedule_grouped  # noqa: E402
from stream_full_rules import q, sh, spark  # noqa: E402


def split(schema: str) -> dict:
    # items left = every pending item of the pair (pair_status.blocking), as in the offline replay and the web
    rows = q(schema, "SELECT status, CASE WHEN status = 'ineligible' THEN 'ruled_out' WHEN blocking >= 3 THEN '3+' "
                     "ELSE blocking::text END, count(*) FROM pair_status WHERE tracked GROUP BY 1, 2 ORDER BY 1, 2")
    out = {"tracked": 0, "ruled_out": 0, "candidates_by_items_left": {}}
    for st, b, n in rows:
        out["tracked"] += n
        if b == "ruled_out":
            out["ruled_out"] += n
        else:
            out["candidates_by_items_left"][b] = out["candidates_by_items_left"].get(b, 0) + n
    return out


def compare_pairs(mine: str, other: str) -> dict:
    """Final pair statuses of two drains of the same run (e.g. rounds vs everything at once): the status must be
    equal for every pair; for pairs not ruled out also blocking / to_confirm (only the failed list may differ)."""
    def load(s):
        return {(p, n): (st, b, tc, tr) for p, n, st, b, tc, tr in q(
            s, "SELECT patient_id, nct_id, status, blocking, to_confirm, tracked FROM pair_status")}
    a, b = load(mine), load(other)
    keys = set(a) | set(b)
    status_diff = [k for k in keys if (a.get(k) or (None,))[0] != (b.get(k) or (None,))[0]]
    cand_diff = [k for k in keys if k not in status_diff and a.get(k) and a[k][0] != "ineligible" and a[k] != b.get(k)]
    return {"pairs": len(keys), "status_different": len(status_diff), "candidates_other_counts": len(cand_diff),
            "examples": [[*k, a.get(k), b.get(k)] for k in (status_diff + cand_diff)[:5]]}


def drain_cmd(a, *extra) -> list[str]:
    mode = ["--one-per-pair", "--first", a.first] if a.mode == "rounds" else []
    if "--dry-run" in extra:
        mode = []
    return [PY, "jobs/11_judge_bridge.py", "--schema", a.schema, "--topic", a.topic, "--judge-batch", "stub",
            "--chunk-size", str(a.chunk_size), "--usd-per-request", str(a.usd_per_request), *mode, *extra]


def last_json(r, prefix):
    ln = [x for x in r.stdout.splitlines() if x.startswith(prefix)][-1]
    return json.loads(ln[len(prefix):])


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--name", default="full1000")
    ap.add_argument("--schema", default="stream_full_1000")
    ap.add_argument("--topic", default="patient-events-full")
    ap.add_argument("--rules", default="full_a_conv3")
    ap.add_argument("--sample", type=int, default=1000)
    ap.add_argument("--chunk-size", type=int, default=2000)
    ap.add_argument("--usd-per-request", type=float, default=0.00012)
    ap.add_argument("--crash-after", default="answered:2")
    ap.add_argument("--consistency", type=float, default=0.1)
    ap.add_argument("--skip-stream", action="store_true", help="evaluate only (offline + compare)")
    ap.add_argument("--shuffle", type=int, default=24, help="as the run was started with")
    ap.add_argument("--compare-with", default=None, help="schema of another drain of the same run (pair statuses)")
    ap.add_argument("--judge-rows", choices=("all", "latest"), default="all", help="as the run was started with")
    ap.add_argument("--mode", choices=("all", "rounds"), default="all",
                    help="all: every pending text criterion at once; rounds: one per pair per round")
    ap.add_argument("--first", choices=("given", "likely-rule-out"), default="likely-rule-out")
    a = ap.parse_args(argv)
    OUT.mkdir(parents=True, exist_ok=True)
    logdir = OUT / f"{a.name}_drain_logs"
    logdir.mkdir(parents=True, exist_ok=True)
    f = OUT / f"{a.name}_drain.json"
    rep = json.loads(f.read_text(encoding="utf-8")) if (a.skip_stream and f.is_file()) else {"name": a.name}
    t0 = time.time()
    if not a.skip_stream:
        sh([PY, "-m", "ctm.store.apply", "--schema", a.schema])  # tables added since the run started
        rep["mode"] = a.mode
        rep["first"] = a.first if a.mode == "rounds" else None
        rep["split_before"] = split(a.schema)
        rep["answers_before"] = q(a.schema, "SELECT count(*) FROM judge_answers")[0][0]
        common = ["--name", a.name, "--schema", a.schema, "--master", "local[16]", "--shuffle-partitions",
                  str(a.shuffle), "--rules", a.rules]
        stream = Proc(spark(["run", *common, "--topic", a.topic, "--max-offsets", "50000", "--trigger", "0 seconds",
                             "--max-idle-s", "300", "--judge-rows", a.judge_rows], name="ctm-stream-full"),
                      logdir / "stream.log")
        r = sh(drain_cmd(a, "--dry-run"))
        rep["dry_run"] = last_json(r, "[drain] dry run (nothing sent) ")
        r = sh(drain_cmd(a, "--dry-run", "--max-to-confirm", "2"))
        rep["dry_run_max_to_confirm_2"] = last_json(r, "[drain] dry run (nothing sent) ")
        r = sh(drain_cmd(a, "--dry-run", "--max-requests", "5000"))
        rep["dry_run_budget_5000"] = last_json(r, "[drain] dry run (nothing sent) ")
        t = time.time()
        r = sh(drain_cmd(a, "--label", "pass1", "--crash-after", a.crash_after), check=False)
        rep["pass1_interrupted"] = {"exit": r.returncode, "wall_s": round(time.time() - t, 1),
                                    "log": [ln for ln in r.stdout.splitlines() if ln.startswith("[drain]")][-6:]}
        rep["chunks_after_crash"] = [list(x) for x in q(a.schema, "SELECT chunk_id, status, n_tasks, n_answers "
                                                                 "FROM judge_chunks ORDER BY 1")]
        t = time.time()
        r = sh(drain_cmd(a, "--label", "pass1-resume"))
        rep["pass1_resume"] = last_json(r, "[drain] done ")
        rep["pass1_resume"]["wall_s_total"] = round(time.time() - t, 1)
        # more passes until nothing is pending (the stub leaves about 5% of a chunk without an answer)
        rep["passes"] = []
        for i in range(2, 8):
            time.sleep(20)  # let the stream apply the last answers
            r = sh(drain_cmd(a, "--dry-run"))
            left = last_json(r, "[drain] dry run (nothing sent) ")["selected_requests"]
            if not left:
                break
            r = sh(drain_cmd(a, "--label", f"pass{i}"))
            rep["passes"].append(last_json(r, "[drain] done "))
        stream.wait()
        subprocess.run(["docker", "rm", "-f", "ctm-stream-full"], capture_output=True)
        rep["chunks"] = [list(x) for x in q(a.schema, "SELECT chunk_id, label, status, n_tasks, n_answers, n_delivered "
                                                     "FROM judge_chunks ORDER BY 1")]
        rep["split_after"] = split(a.schema)
        rep["answer_outcomes"] = dict(q(a.schema, "SELECT outcome, count(*) FROM judge_answers GROUP BY 1"))
        rep["tasks_by_status"] = [list(x) for x in q(a.schema, "SELECT status, coalesce(view_status, '-'), count(*) "
                                                              "FROM judge_tasks GROUP BY 1, 2 ORDER BY 1, 2")]
        rep["answer_changes"] = {f"{x}->{y}": n for x, y, n in q(
            a.schema, "SELECT from_status, to_status, count(*) FROM status_changes WHERE trigger = 'answer' "
                      "AND from_status IS DISTINCT FROM to_status GROUP BY 1, 2")}
        # what a later "ask one at a time, stop at the first rule-out" analysis needs: per pair, the text
        # criteria asked and their verdicts
        rep["per_pair_answers"] = dict(zip(("pairs_with_answers", "answers", "max_per_pair"), q(
            a.schema, "SELECT count(*), sum(n), max(n) FROM (SELECT patient_id, nct_id, count(*) n FROM judge_answers "
                      "WHERE outcome = 'applied' GROUP BY 1, 2) x")[0]))
        rep["drain_wall_s"] = round(time.time() - t0, 1)
    # offline replay fed the same answers
    sched = OUT / f"{a.name}_drain_schedule.jsonl"
    rep["schedule_rows"] = export_schedule_grouped(a.schema, sched)
    ref = f"R5S_{a.name}_drain_offline_schedule"
    t = time.time()
    sh([PY, "jobs/06_local_replay.py", "--rules", a.rules, "--sample", str(a.sample), "--workers", "14", "--parts",
        "70", "--balance", "--cascade", "--consistency-fraction", str(a.consistency), "--judge", "schedule",
        "--answer-schedule", str(sched), "--run-name", ref])
    rep["offline_wall_s"] = round(time.time() - t, 1)
    refdir = REPO / "data/processed/replay" / ref
    m = json.loads((refdir / "metrics.json").read_text(encoding="utf-8"))
    c = m["consistency"]
    rep["offline"] = {"run": ref, "criterion_results_compared": sum(c["criterion_results_compared"].values()),
                      "criterion_mismatches": c["criterion_mismatches"], "trial_mismatches": c["trial_mismatches"],
                      "engine": {k: m["engines"]["ours_burst"].get(k) for k in (
                          "judge_requests", "answers_received", "answers_applied", "answers_stale",
                          "answers_duplicate", "answers_untracked", "status_changes")}}
    out = OUT / f"{a.name}_drain_compare.json"
    sh([PY, "scripts/stream_compare.py", "--schema", a.schema, "--reference", str(refdir), "--out", str(out)],
       check=False)
    cmp_ = json.loads(out.read_text(encoding="utf-8"))
    rep["identical"] = cmp_["identical"]
    rep["compare"] = {
        "status_changes": {k: cmp_["status_changes"][k] for k in ("offline", "stream", "only_offline", "only_stream")},
        "final_pairs": {k: cmp_["final_pairs"][k] for k in ("offline", "stream", "different")},
        "counters_different": cmp_.get("counters", {}).get("different"),
        "candidate_picture_different": cmp_["candidate_picture"]["different"]}
    if a.compare_with:
        rep["vs_" + a.compare_with] = compare_pairs(a.schema, a.compare_with)
    f.write_text(json.dumps(rep, indent=1, default=str), encoding="utf-8")
    print(json.dumps({k: rep.get(k) for k in ("identical", "compare", "split_before", "split_after",
                                              "vs_" + str(a.compare_with))}, indent=1))
    print(f"DRAIN CHECK {'PASSED: identical' if rep['identical'] else 'FAILED: different'}")
    return 0 if rep["identical"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
