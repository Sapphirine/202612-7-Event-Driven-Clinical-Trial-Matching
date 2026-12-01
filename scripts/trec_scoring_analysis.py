"""TREC 2021 ranking: paired comparison of trial scorings, tie diagnostics, candidate scorings, split check
and bounds for the pairs with missing answers. Reads the stored answers only (no API calls).

    python scripts/trec_scoring_analysis.py --option topics:20:6893

Writes data/processed/judge/trec2021/scoring_analysis_<option>.json (the score file of ``trec_rank.py score``
is not touched). Candidates and the choice rule were fixed beforehand in
data/processed/judge/trec2021/scoring_candidates_prereg.json; see ``ctm.judge.ranking_analysis``.
"""
from __future__ import annotations

import argparse
import json
import random
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

import trec_rank as tr  # noqa: E402
from ctm.judge.ranking import METRICS, bootstrap_ci, evaluate, per_topic  # noqa: E402
from ctm.judge.ranking import SCORINGS  # noqa: E402
from ctm.judge.ranking_analysis import (BASELINES, CANDIDATES, DIAGNOSTIC_KEYS, KEYS, auroc_cross,  # noqa: E402
                                        auroc_gap_decomposition, keys_to_scores, pair_counts, paired_test,
                                        tie_profile)

FAV = {"inclusion": "met", "exclusion": "not_met"}
UNFAV = {"inclusion": "not_met", "exclusion": "met"}
AUC = "auroc_eligible_vs_excluded_mean"


def load(option: str):
    topics = tr.load_topics()
    pairs = tr.pairs_for(option, topics)
    reqs, _ = tr.requests_for(pairs)
    f = tr.OUT / f"answers_{option.replace(':', '_')}.jsonl"
    ans = {}
    with f.open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                a = json.loads(line)
                ans[a["request_id"]] = a["verdict"]
    by_pair, missing = defaultdict(list), defaultdict(list)
    for r in reqs:
        k = (r["patient_id"], r["trial_id"])
        v = ans.get(r["request_id"])
        if v is None:
            missing[k].append(r["criterion_kind"])
        else:
            by_pair[k].append((r["criterion_kind"], v))
    qrels = defaultdict(dict)
    for t, trial, lab in pairs:
        qrels[t["patient_id"]][trial["NCTID"]] = lab
    return pairs, by_pair, missing, qrels


def counts_for(pairs, by_pair, missing, fill=None):
    """pair_counts per (topic, trial); pairs with missing answers dropped unless ``fill(label, kind)`` is given."""
    out = defaultdict(dict)
    for t, trial, lab in pairs:
        k = (t["patient_id"], trial["NCTID"])
        vs = list(by_pair.get(k, []))
        if k in missing:
            if fill is None:
                continue
            vs += [(kind, fill(lab, kind)) for kind in missing[k]]
        out[k[0]][k[1]] = pair_counts(vs)
    return out


def scores_for(counts, name):
    key = KEYS.get(name) or DIAGNOSTIC_KEYS[name]
    return keys_to_scores({t: {x: key(c) for x, c in d.items()} for t, d in counts.items()})


def j_value(per, topics):
    nd = [per[t]["ndcg@10"] for t in topics]
    au = [per[t][AUC] for t in topics if per[t][AUC] is not None]
    return (sum(nd) / len(nd) + sum(au) / len(au)) / 2


def choose(pers, names, topics):
    """Highest J; within 0.002 prefer fewer key components, then listed order (prereg rule)."""
    js = {n: j_value(pers[n], topics) for n in names}
    best = max(js.values())
    near = [n for n in names if best - js[n] <= 0.002]
    ncomp = {n: len(KEYS[n]({"ours": 0, "linear": 0, "frac": 0, "tier": 0, "blocking": 0})) for n in names}
    return sorted(near, key=lambda n: (ncomp[n], names.index(n)))[0], {n: round(v, 4) for n, v in js.items()}


def r4(x):
    return None if x is None else round(x, 4)


def diagnostics(counts, scores, qrels):
    """Score distributions per label, tie structure, the AUROC gap decomposition, ruled-out reasons."""
    out = {}
    # status / reason per label
    per_label = defaultdict(Counter)
    for t, d in counts.items():
        for x, c in d.items():
            lab = qrels[t][x]
            L = per_label[lab]
            L["pairs"] += 1
            L[("ruled_out", "possible", "eligible")[c["tier"]]] += 1
            if c["tier"] == 0:
                why = "both" if c["inc_not"] and c["exc_met"] else "inclusion_not_met_only" if c["inc_not"] \
                    else "exclusion_met_only"
                L["ruled_out_" + why] += 1
                L["ruled_out_exactly_1_fail"] += c["failed"] == 1
            if c["tier"] == 1:
                L["possible_with_exclusion_unknown"] += c["exc_unk"] > 0
                L["possible_frac_1"] += c["frac"] == 1.0
            L["ours=-1"] += c["ours"] == -1.0
            L["ours=0_not_ruled_out"] += c["ours"] == 0.0
            L["ours_in_(0,1)"] += 0.0 < c["ours"] < 1.0
            L["ours=1"] += c["ours"] == 1.0
    out["by_label"] = {str(k): dict(v) for k, v in sorted(per_label.items())}
    # mean counts per label
    means = {}
    for lab in (0, 1, 2):
        cs = [c for t, d in counts.items() for x, c in d.items() if qrels[t][x] == lab]
        means[str(lab)] = {f: round(statistics.mean(c[f] for c in cs), 3) for f in
                           ("inc_met", "inc_not", "inc_unk", "exc_met", "exc_not", "exc_unk", "frac", "failed",
                            "pending", "linear")}
    out["mean_counts_by_label"] = means
    # linear score distribution inside the ruled-out block, per label
    rb = {}
    for lab in (0, 1, 2):
        ls = sorted(c["linear"] for t, d in counts.items() for x, c in d.items() if qrels[t][x] == lab and c["tier"] == 0)
        if ls:
            rb[str(lab)] = {"n": len(ls), "linear_mean": round(statistics.mean(ls), 4),
                            "linear_median": round(statistics.median(ls), 4),
                            "share_linear_le_-1.5": round(sum(v <= -1.5 for v in ls) / len(ls), 4),
                            "frac_mean": round(statistics.mean(c["frac"] for t, d in counts.items() for x, c in d.items()
                                                               if qrels[t][x] == lab and c["tier"] == 0), 4)}
    out["ruled_out_block_by_label"] = rb
    # ties per topic and scoring
    ties = {}
    for name, sc in scores.items():
        rows = {t: tie_profile(sc[t], qrels[t]) for t in sorted(sc)}
        ties[name] = {"per_topic": {t: {k: (r4(v) if isinstance(v, float) else v) for k, v in r.items()}
                                    for t, r in rows.items()},
                      "distinct_median": statistics.median(r["distinct"] for r in rows.values()),
                      "largest_group_share_mean": r4(statistics.mean(r["largest_group_share"] for r in rows.values())),
                      "in_tied_groups_mean": r4(statistics.mean(r["pairs_in_groups_of_2plus"] for r in rows.values()))}
    out["ties"] = ties
    # eligible-vs-excluded pairs: ours vs linear outcomes, contribution to the AUROC gap
    cross = {t: auroc_cross(scores["ours"][t], scores["trialgpt_linear"][t], qrels[t]) for t in scores["ours"]}
    out["auroc_gap_ours_to_linear"] = auroc_gap_decomposition(cross)
    cross_rest = {t: auroc_cross(scores["ours"][t], scores["trialgpt_linear"][t], qrels[t], 2, (0, 1))
                  for t in scores["ours"]}
    out["auroc_gap_ours_to_linear_eligible_vs_rest"] = auroc_gap_decomposition(cross_rest)
    # pairs tied under ours, by the tied value: count and AUROC inside the group using linear as tie-breaker
    tied = defaultdict(Counter)
    for t in scores["ours"]:
        o, lin, q = scores["ours"][t], scores["trialgpt_linear"][t], qrels[t]
        ov = {x: counts[t][x]["ours"] for x in o}
        pos = [x for x in o if q[x] == 2]
        neg = [x for x in o if q[x] == 1]
        for p in pos:
            for n in neg:
                if o[p] == o[n]:
                    g = "-1 (ruled out)" if ov[p] == -1 else "0" if ov[p] == 0 else "1" if ov[p] == 1 else "(0,1)"
                    tied[g]["pairs"] += 1
                    tied[g]["linear_" + ("win" if lin[p] > lin[n] else "tie" if lin[p] == lin[n] else "loss")] += 1
    tot_pairs = sum(sum(c.values()) for c in cross.values())
    out["ours_tied_eligible_vs_excluded"] = {
        g: {**dict(c), "share_of_all_pairs": r4(c["pairs"] / tot_pairs),
            "auroc_within_by_linear": r4((c["linear_win"] + 0.5 * c["linear_tie"]) / c["pairs"])}
        for g, c in sorted(tied.items())}
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--option", default="topics:20:6893")
    ap.add_argument("--n-boot", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=6893)
    a = ap.parse_args()

    pairs, by_pair, missing, qrels = load(a.option)
    counts = counts_for(pairs, by_pair, missing)
    names = list(BASELINES) + list(CANDIDATES)
    scores = {n: scores_for(counts, n) for n in names}
    pers = {n: per_topic(scores[n], qrels) for n in names}
    rep = {"option": a.option, "pairs": len(pairs), "pairs_scored": sum(len(d) for d in counts.values()),
           "pairs_with_missing_answers": len(missing), "requests_missing": sum(len(v) for v in missing.values()),
           "prereg": "scoring_candidates_prereg.json"}
    rep["metrics"] = {}
    for n in names:
        ev = evaluate(scores[n], qrels)
        ev["ci95_bootstrap_topics"] = bootstrap_ci(pers[n], n_boot=a.n_boot, seed=a.seed)
        rep["metrics"][n] = ev
    ms = list(METRICS())
    # check: the baselines reproduce trec_rank.py score
    old = json.loads((tr.OUT / f"score_{a.option.replace(':', '_')}.json").read_text(encoding="utf-8"))
    rep["baseline_matches_score_file"] = all(rep["metrics"][n][m] == old[n][m] for n in BASELINES for m in ms)

    comps = [("ours", "trialgpt_linear")] + [("ours", c) for c in CANDIDATES] + [("trialgpt_linear", c) for c in CANDIDATES]
    rep["paired"] = {f"{x}->{y}": {m: paired_test(pers[x], pers[y], m, a.n_boot, a.seed) for m in ms} for x, y in comps}

    rep["diagnostics"] = diagnostics(counts, {n: scores[n] for n in ("ours", "trialgpt_linear")}, qrels)

    # explanation chain ours -> ours_then_frac -> ours_then_linear_exact -> ours_then_linear (diagnostic, not candidates)
    for n in DIAGNOSTIC_KEYS:
        scores[n] = scores_for(counts, n)
        pers[n] = per_topic(scores[n], qrels)
        rep["metrics"][n] = evaluate(scores[n], qrels)
    chain = ["ours", "ours_then_frac", "ours_then_linear_exact", "ours_then_linear", "trialgpt_linear"]
    rep["paired_chain"] = {f"{x}->{y}": {m: {k: v for k, v in paired_test(pers[x], pers[y], m, a.n_boot, a.seed).items()
                                             if k != "per_topic"} for m in ms}
                           for x, y in zip(chain, chain[1:])}
    flat = [c for d in counts.values() for c in d.values()]
    rep["diagnostics"]["edge_ruled_out_linear_within_1e-6_below_0"] = sum(
        c["tier"] == 0 and -1e-6 <= c["linear"] < 0 for c in flat)
    rep["diagnostics"]["ruled_out_linear_at_least_0"] = sum(c["tier"] == 0 and c["linear"] >= 0 for c in flat)
    rep["diagnostics"]["edge_ruled_out_exclusion_only_frac_1"] = sum(
        c["tier"] == 0 and c["inc_not"] == 0 and c["frac"] == 1.0 for c in flat)
    rep["diagnostics"]["not_ruled_out_frac_1_by_label"] = dict(sorted(Counter(
        qrels[t][x] for t, d in counts.items() for x, c in d.items() if c["tier"] > 0 and c["frac"] == 1.0).items()))
    # the float scoring added to ctm.judge.ranking gives the same metrics as the tuple key
    fl = defaultdict(dict)
    for t, d in counts.items():
        for x in d:
            fl[t][x] = SCORINGS["ours_then_linear"](by_pair[(t, x)])
    ev_fl = evaluate(fl, qrels)
    rep["float_scoring_matches_key"] = all(ev_fl[m] == rep["metrics"]["ours_then_linear"][m]
                                           for m in ms + ["auroc_eligible_vs_excluded_pooled"])

    topics = sorted(pers["ours"])
    best, js = choose(pers, list(CANDIDATES), topics)
    rep["choice_full"] = {"J": js, "J_baselines": {n: round(j_value(pers[n], topics), 4) for n in BASELINES},
                          "chosen": best}
    sh = list(topics)
    random.Random(a.seed).shuffle(sh)
    halves = {"A": sorted(sh[:len(sh) // 2]), "B": sorted(sh[len(sh) // 2:])}
    split = {"halves": halves}
    for on, rep_on in (("A", "B"), ("B", "A")):
        c, jsel = choose(pers, list(CANDIDATES), halves[on])
        held = halves[rep_on]
        split[f"choose_on_{on}"] = {
            "J_on_choice_half": jsel, "chosen": c,
            "held_out_J": {n: round(j_value(pers[n], held), 4) for n in names},
            "held_out_J_diff_vs_ours": round(j_value(pers[c], held) - j_value(pers["ours"], held), 4),
            "held_out_paired_vs_ours": {m: {k: v for k, v in paired_test(pers["ours"], pers[c], m, a.n_boot, a.seed,
                                                                           held).items() if k != "per_topic"}
                                        for m in ("ndcg@10", AUC)}}
    rep["split_check"] = split

    p_auc = rep["paired"][f"ours->{best}"][AUC]["ci95"]
    p_nd = rep["paired"][f"ours->{best}"]["ndcg@10"]["ci95"]
    rep["adoption"] = {"i_auroc_ci_excludes_0": p_auc[0] > 0 or p_auc[1] < 0,
                       "ii_ndcg_ci_not_entirely_below_0": p_nd[1] >= 0,
                       "iii_split_held_out_positive_both": all(split[f"choose_on_{h}"]["held_out_J_diff_vs_ours"] > 0
                                                               for h in ("A", "B"))}
    rep["adoption"]["adopt"] = all(rep["adoption"].values())

    fills = {"favourable": lambda lab, k: FAV[k], "unfavourable": lambda lab, k: UNFAV[k],
             "unknown": lambda lab, k: "unknown",
             "adversarial": lambda lab, k: UNFAV[k] if lab == 2 else FAV[k],
             "oracle": lambda lab, k: FAV[k] if lab == 2 else UNFAV[k]}
    lab_missing = Counter(qrels[t][x] for t, x in missing)
    bounds = {"missing_pairs_by_label": {str(k): v for k, v in sorted(lab_missing.items())}}
    for fname, fn in fills.items():
        cf = counts_for(pairs, by_pair, missing, fn)
        bounds[fname] = {n: {m: v for m, v in evaluate(scores_for(cf, n), qrels).items()}
                         for n in ("ours", "trialgpt_linear", best)}
    rep["missing_bounds"] = bounds

    out = tr.OUT / f"scoring_analysis_{a.option.replace(':', '_')}.json"
    out.write_text(json.dumps(rep, indent=1), encoding="utf-8")
    print(json.dumps({"out": str(out.relative_to(ROOT)), "baseline_matches_score_file": rep["baseline_matches_score_file"],
                      "float_scoring_matches_key": rep["float_scoring_matches_key"],
                      "chosen": best, "adoption": rep["adoption"]}, indent=1))


if __name__ == "__main__":
    main()
