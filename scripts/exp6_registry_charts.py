"""Experiment 6, figures: draws the charts from the small tables written by ``scripts/exp6_registry_stats.py`` and
measures the precision of the recognition rules from the hand-check verdicts kept next to the figures.

    .venv\\Scripts\\python.exe scripts\\exp6_registry_charts.py

Inputs : data/processed/stats/exp6/*.csv, exp6_summary.json;
         docs/figures/exp6_handcheck_populations.csv, docs/figures/exp6_handcheck_thresholds.csv (verdicts)
Outputs: docs/figures/exp6_*.png / .svg,
         data/processed/stats/exp6/precision.json and captions_exp6.txt (the figure captions; git-ignored)
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from ctm.analysis.conditions import DISEASE_LABELS, PERIODS  # noqa: E402
from ctm.analysis.figstyle import GREY, LINESTYLES, MARKERS, OKABE_ITO, apply_style, save  # noqa: E402
from ctm.analysis.populations import POPULATIONS, wilson  # noqa: E402
from ctm.analysis.thresholds import LABS  # noqa: E402

STATS = REPO / "data" / "processed" / "stats" / "exp6"
FIG = REPO / "docs" / "figures"
CAPTIONS = STATS / "captions_exp6.txt"  # figure captions (git-ignored); the figures go to docs/figures/
POP_FIRST_YEAR = 2005   # earlier years: few registered trials, many in the old format without exclusion rows


def precision() -> dict:
    v = pd.read_csv(FIG / "exp6_handcheck_populations.csv", dtype={"verdict": str})
    out = {"populations": {}, "how_drawn": (
        "for each population, the 30 matched exclusion rows (of interventional trials with a first-posting year) "
        "with the smallest blake2b key of (6893, population, criterion_id); every row read against its full "
        "text. verdict 1 = the criterion excludes (some of) that population on account of that condition; "
        "0 = it does not; borderline counted as wrong in the strict figure and as right in the lenient one")}
    tot_s = tot_l = tot_n = 0
    for p in POPULATIONS:
        d = v[v["population"] == p]
        n = len(d)
        s = int((d["verdict"] == "1").sum())
        lenient = s + int((d["verdict"] == "borderline").sum())
        lo, hi = wilson(s, n)
        out["populations"][p] = {"n": n, "correct_strict": s, "correct_lenient": lenient,
                                 "precision_strict": round(s / n, 3), "wilson95_strict": [round(lo, 3), round(hi, 3)]}
        tot_s += s; tot_l += lenient; tot_n += n
    lo, hi = wilson(tot_s, tot_n)
    out["overall"] = {"n": tot_n, "correct_strict": tot_s, "correct_lenient": tot_l,
                      "precision_strict": round(tot_s / tot_n, 3), "wilson95_strict": [round(lo, 3), round(hi, 3)],
                      "note": "unweighted over five strata of 30; each population has its own figure"}
    t = pd.read_csv(FIG / "exp6_handcheck_thresholds.csv")
    k, n = int((t["verdict"] == 1).sum()), len(t)
    lo, hi = wilson(k, n)
    out["thresholds"] = {"n": n, "correct": k, "precision": round(k / n, 3), "wilson95": [round(lo, 3), round(hi, 3)],
                         "how_drawn": "100 distinct (criterion, lab, side, value) limits with the smallest blake2b key "
                                      "of (6893, 'threshold', criterion_id, lab, side, value); verdict 1 = lab, side and "
                                      "value agree with the criterion text"}
    return out


def fig_age_by_year(plt) -> str:
    d = pd.read_csv(STATS / "age_by_year_adult.csv").sort_values("first_post_year")
    fig, (ax, bx) = plt.subplots(2, 1, figsize=(6.5, 4.6), sharex=True, gridspec_kw={"height_ratios": [2.3, 1]})
    series = [("share_upper", "Any upper age limit"), ("share_le75", "Upper limit \u2264 75 years"),
              ("share_le65", "Upper limit \u2264 65 years")]
    for i, (c, lab) in enumerate(series):
        ax.plot(d["first_post_year"], 100 * d[c], color=OKABE_ITO[i], marker=MARKERS[i], ls=LINESTYLES[i], label=lab)
    ax.set_ylabel("Share of trials (%)")
    ax.set_ylim(0, 70)
    ax.legend(loc="lower right", ncol=1)
    n = int(d["trials"].sum())
    ax.set_title(f"Upper age limits in adult interventional trials, by year of first posting (n = {n:,})")
    bx.bar(d["first_post_year"], d["trials"] / 1000, color=GREY, width=0.8)
    bx.set_ylabel("Trials (thousands)")
    bx.set_xlabel("Year of first posting (2026 = Jan to 24 Nov)")
    save(fig, FIG, "exp6_age_upper_limit_by_year")
    plt.close(fig)
    return (f"exp6_age_upper_limit_by_year: adult interventional trials (study_type INTERVENTIONAL, upper age limit "
            f"missing or >= 18 years), n = {n:,}; share with the structured maximum-age field set, and with it <= 75 / "
            f"<= 65 years; lower panel = trials per year (denominator). Per-year counts: "
            f"data/processed/stats/exp6/age_by_year_adult.csv.")


def fig_age_by_disease(plt) -> str:
    d = pd.read_csv(STATS / "age_by_disease_period_adult.csv")
    dis = list(DISEASE_LABELS)
    fig, axes = plt.subplots(2, 4, figsize=(6.5, 4.4), sharex=True, sharey=True)
    x = np.arange(len(PERIODS))
    for ax, name in zip(axes.ravel(), dis):
        s = d[d["disease"] == name].set_index("period").reindex(PERIODS)
        ax.plot(x, 100 * s["share_upper"], color=OKABE_ITO[0], marker=MARKERS[0], ls=LINESTYLES[0], label="Any limit")
        ax.plot(x, 100 * s["share_le75"], color=OKABE_ITO[1], marker=MARKERS[1], ls=LINESTYLES[1], label="\u2264 75 years")
        ax.plot(x, 100 * s["share_le65"], color=OKABE_ITO[2], marker=MARKERS[2], ls=LINESTYLES[2], label="\u2264 65 years")
        ax.set_title(f"{DISEASE_LABELS[name]}\n(n = {int(s['trials'].sum()):,})", fontsize=8)
        ax.set_ylim(0, 85)
        ax.set_xticks(x, ["99-05", "06-10", "11-15", "16-20", "21-26"], rotation=45)
    for ax in axes[:, 0]:
        ax.set_ylabel("Share of trials (%)")
    h, lab = axes[0, 0].get_legend_handles_labels()
    fig.suptitle("Upper age limits by focus disease and period of first posting (adult interventional trials)",
                 fontsize=10)
    fig.tight_layout(rect=(0, 0.06, 1, 1))
    fig.legend(h, lab, loc="lower center", ncol=3, bbox_to_anchor=(0.5, 0.0))
    save(fig, FIG, "exp6_age_upper_limit_by_disease")
    plt.close(fig)
    return ("exp6_age_upper_limit_by_disease: same denominator as above, restricted to trials of each focus disease "
            "(condition-text or MeSH rule of jobs/03_registry_stats.py; all statuses; a trial can be in several "
            "diseases); n per panel is the sum over periods. Per-period counts: age_by_disease_period_adult.csv; "
            "per-year counts: age_by_disease_year_adult.csv.")


def fig_age_values(plt) -> str:
    d = pd.read_csv(STATS / "age_limit_values_adult.csv")
    tot = pd.read_csv(STATS / "age_by_disease_period_adult.csv")
    tot = tot[tot["disease"] == "all_adult_interventional"].set_index("period")["trials"]
    cats = [("< 65", lambda v: v < 65), ("65", lambda v: v == 65), ("66-74", lambda v: (v > 65) & (v < 75)),
            ("75", lambda v: v == 75), ("76-85", lambda v: (v > 75) & (v <= 85)), ("> 85", lambda v: v > 85)]
    import matplotlib

    cmap = matplotlib.colormaps["cividis"]
    fig, ax = plt.subplots(figsize=(6.5, 2.7))
    left = np.zeros(len(PERIODS))
    for i, (lab, f) in enumerate(cats):
        vals = np.array([d[(d["period"] == p) & f(d["limit_years"])]["trials"].sum() / tot[p] * 100 for p in PERIODS])
        ax.barh(range(len(PERIODS)), vals, left=left, color=cmap(i / (len(cats) - 1)), edgecolor="white",
                linewidth=0.5, label=lab)
        for j, v in enumerate(vals):
            if v >= 4:
                ax.text(left[j] + v / 2, j, f"{v:.0f}", ha="center", va="center", fontsize=7,
                        color="white" if i < 3 else "black")
        left += vals
    ax.set_yticks(range(len(PERIODS)), [f"{p}\n(n = {int(tot[p]):,})" for p in PERIODS])
    ax.invert_yaxis()
    ax.set_xlim(0, 70)
    ax.set_xlabel("Share of adult interventional trials with an upper age limit in this range (%); "
                  "the rest have no upper limit")
    ax.legend(title="Upper age limit (years)", ncol=6, loc="upper center", bbox_to_anchor=(0.5, -0.2), fontsize=7,
              title_fontsize=8)
    ax.set_title("Where the upper age limit is set, by period of first posting")
    ax.grid(axis="y", visible=False)
    save(fig, FIG, "exp6_age_limit_values")
    plt.close(fig)
    return ("exp6_age_limit_values: same denominator as the first figure, split by period; each bar segment is the "
            "share of all adult interventional trials of that period whose maximum age (rounded to whole years) "
            "falls in the range. Counts per value: age_limit_values_adult.csv.")


def fig_populations_by_year(plt, prec: dict) -> str:
    d = pd.read_csv(STATS / "populations_by_year.csv").sort_values("first_post_year")
    d = d[d["first_post_year"] >= POP_FIRST_YEAR]
    fig, (ax, bx) = plt.subplots(2, 1, figsize=(6.5, 4.8), sharex=True, gridspec_kw={"height_ratios": [2.3, 1]})
    for i, p in enumerate(POPULATIONS):
        pr = prec["populations"][p]
        ax.plot(d["first_post_year"], 100 * d[f"share_{p}"], color=OKABE_ITO[i], marker=MARKERS[i], ls=LINESTYLES[i],
                label=f"{POPULATIONS[p].label} (rule precision {100 * pr['precision_strict']:.0f}%, n = {pr['n']})")
    ax.set_ylabel("Trials excluding the group (%)")
    ax.set_ylim(0, 60)
    ax.legend(loc="upper left", ncol=2, fontsize=7)
    n = int(d["trials"].sum())
    ax.set_title(f"Exclusion of five populations, interventional trials {POP_FIRST_YEAR}-2026 (n = {n:,})")
    bx.bar(d["first_post_year"], d["trials"] / 1000, color=GREY, width=0.8, label="Trials with exclusion criteria")
    bx.plot(d["first_post_year"], d["interventional_trials"] / 1000, color="black", lw=1, ls="--",
            label="All interventional trials")
    bx.set_ylabel("Trials (thousands)")
    bx.set_xlabel("Year of first posting (2026 = Jan to 24 Nov)")
    bx.legend(loc="upper left", fontsize=7)
    save(fig, FIG, "exp6_population_exclusions_by_year")
    plt.close(fig)
    return (f"exp6_population_exclusions_by_year: denominator = interventional trials first posted {POP_FIRST_YEAR}-2026 "
            f"with at least one exclusion-polarity criterion row (n = {n:,}; lower panel, bars; the dashed line is "
            f"all interventional trials, the gap is trials without exclusion rows, e.g. the old cancer format). A trial "
            f"counts for a group when any of its exclusion rows matches that group's keyword rule "
            f"(ctm.analysis.populations; regex over the criterion text). Precision measured on 30 random matched rows "
            f"per group (seed 6893), strict reading. Recall was not measured: exclusions worded in ways the rule misses "
            f"are not counted, while false matches are, so the error can go either way. Earlier years and all counts: populations_by_year.csv.")


def fig_populations_by_disease(plt) -> str:
    d = pd.read_csv(STATS / "populations_by_disease.csv")
    d = d[d["by"] == "period"]
    rows = ["all"] + list(DISEASE_LABELS)
    pops = list(POPULATIONS)
    sub = d.groupby("disease")[["trials"] + [f"n_{p}" for p in pops]].sum()
    mat = np.array([[sub.loc[r, f"n_{p}"] / sub.loc[r, "trials"] * 100 for p in pops] for r in rows])
    fig, ax = plt.subplots(figsize=(6.5, 3.6))
    im = ax.imshow(mat, cmap="cividis", vmin=0, vmax=80, aspect="auto")
    for i in range(len(rows)):
        for j in range(len(pops)):
            ax.text(j, i, f"{mat[i, j]:.0f}", ha="center", va="center", fontsize=8,
                    color="white" if mat[i, j] < 45 else "black")
    short = {"pregnancy": "Pregnant or\nbreastfeeding", "renal": "Renal\nimpairment", "hepatic": "Hepatic\nimpairment",
             "hiv": "People\nwith HIV", "mental": "Mental\nillness"}
    ax.set_xticks(range(len(pops)), [short[p] for p in pops], fontsize=8)
    ax.set_yticks(range(len(rows)), [("All interventional" if r == "all" else DISEASE_LABELS[r])
                                     + f" (n = {int(sub.loc[r, 'trials']):,})" for r in rows], fontsize=8)
    ax.grid(False)
    cb = fig.colorbar(im, ax=ax, fraction=0.04, pad=0.02)
    cb.set_label("Trials excluding the group (%)")
    ax.set_title("Share of trials that exclude each population, by focus disease (1999-2026)")
    save(fig, FIG, "exp6_population_exclusions_by_disease")
    plt.close(fig)
    return ("exp6_population_exclusions_by_disease: same denominator and rule as the by-year figure but all years "
            "1999-2026, restricted to each focus disease (jobs/03 rule, all statuses). Per-period and per-year counts "
            "per disease: populations_by_disease.csv.")


def fig_thresholds(plt, prec: dict) -> str:
    c = pd.read_csv(STATS / "thresholds_counts.csv")
    labs = ["egfr", "hba1c", "bmi", "sbp"]
    names = {v[0]: v[1] for v in LABS.values()}
    xr = {"egfr": (0, 100), "hba1c": (5, 13), "bmi": (15, 50), "sbp": (80, 200)}
    fig, axes = plt.subplots(2, 2, figsize=(6.5, 5.2))
    summ = json.loads((STATS / "exp6_summary.json").read_text(encoding="utf-8"))["thresholds"]
    for ax, lab in zip(axes.ravel(), labs):
        s = c[c["lab"] == lab]
        lo, hi = xr[lab]
        span = hi - lo
        w = span / 90
        for k, (side, txt) in enumerate([("lower", "Lower limit (needs value \u2265 / >)"),
                                         ("upper", "Upper limit (needs value \u2264 / <)")]):
            t = s[(s["side"] == side) & s["value"].between(lo, hi)]
            ax.bar(t["value"] + (k - 0.5) * w, t["trials"], width=w, color=OKABE_ITO[k], label=txt,
                   hatch=None if k == 0 else "///", edgecolor=OKABE_ITO[k], linewidth=0.3)
        nl = int(s[s["side"] == "lower"]["trials"].sum())
        nu = int(s[s["side"] == "upper"]["trials"].sum())
        out = int(s[~s["value"].between(lo, hi)]["trials"].sum())
        ax.set_title(f"{names[lab]}: {nl} lower, {nu} upper" + (f" ({out} off-axis)" if out else ""), fontsize=8)
        ax.set_xlim(lo, hi)
        ax.set_ylabel("Trials")
        ax.set_xlabel(names[lab])
    h, labels = axes[0, 0].get_legend_handles_labels()
    t = prec["thresholds"]
    fig.suptitle(f"Eligibility limits in the converted rules of the five chronic diseases "
                 f"({summ['trials_with_any_limit']} of 1,795 trials have one)", fontsize=10)
    fig.tight_layout(rect=(0, 0.05, 1, 1))
    fig.legend(h, labels, loc="lower center", ncol=2, bbox_to_anchor=(0.5, 0.0))
    save(fig, FIG, "exp6_lab_thresholds")
    plt.close(fig)
    return ("exp6_lab_thresholds: trials = the 1,795 recruiting interventional trials of the five chronic diseases "
            "converted in full_a; a limit is a lab atom with a numeric bound in a criterion with status rule (full or "
            "partial), turned into the side on which a patient stays eligible (polarity and enclosing not nodes "
            "taken into account; ctm.analysis.thresholds); counted once per (trial, lab, side, value); excluded "
            "two-sided bands left out. Extraction precision on 100 random limits (seed 6893): "
            f"{t['correct']}/{t['n']} (Wilson 95% {t['wilson95'][0]:.2f}-{t['wilson95'][1]:.2f}). This checks our "
            "reading of the rules against the text, not the converter's recall. Counts: thresholds_counts.csv.")


def main(argv=None) -> int:
    import argparse

    argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter).parse_args(argv)
    apply_style()
    import matplotlib.pyplot as plt

    prec = precision()
    (STATS / "precision.json").write_text(json.dumps(prec, indent=1), encoding="utf-8")
    caps = [fig_age_by_year(plt), fig_age_by_disease(plt), fig_age_values(plt),
            fig_populations_by_year(plt, prec), fig_populations_by_disease(plt), fig_thresholds(plt, prec)]
    rules = "\n".join(f"  {p}: match {POPULATIONS[p].match}" + (f"\n      after deleting {POPULATIONS[p].drop}"
                                                                if POPULATIONS[p].drop else "") for p in POPULATIONS)
    text = ("Experiment 6 figures (generated by scripts/exp6_registry_charts.py; numbers in data/processed/stats/exp6/)\n\n"
            + "\n\n".join(caps) + "\n\nPopulation keyword rules (case-insensitive unless marked, exclusion rows only):\n"
            + rules + "\n\nRule precision (hand check):\n" + json.dumps(prec, indent=1) + "\n")
    CAPTIONS.parent.mkdir(parents=True, exist_ok=True)
    CAPTIONS.write_text(text, encoding="utf-8", newline="\n")
    print(json.dumps(prec, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
