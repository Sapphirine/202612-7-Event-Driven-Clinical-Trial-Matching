"""Generate a Synthea population (CSV only) and profile it.

Usage (from the repo root):

    # pilot, 1,000 patients
    python scripts/gen_synthea.py generate -p 1000 --out data/synthea/pilot_1000
    python scripts/gen_synthea.py analyze  data/synthea/pilot_1000

    # full population: change only -p and --out
    python scripts/gen_synthea.py generate -p 20000 --out data/synthea/full_20k

The jar is tools/synthea/synthea-with-dependencies.jar (Synthea v4.0.0) and is
run with Java 17 or newer (we use 21): --java, else $SYNTHEA_JAVA, else $JAVA_HOME/bin/java, else `java` on PATH.
All settings that change the output are written to <out>/run_meta.json.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
JAR = REPO / "tools" / "synthea" / "synthea-with-dependencies.jar"


def default_java() -> str:
    """$SYNTHEA_JAVA, else java under $JAVA_HOME, else `java` on PATH."""
    if os.environ.get("SYNTHEA_JAVA"):
        return os.environ["SYNTHEA_JAVA"]
    exe = "java.exe" if sys.platform == "win32" else "java"
    home = os.environ.get("JAVA_HOME")
    if home and (Path(home) / "bin" / exe).is_file():
        return str(Path(home) / "bin" / exe)
    return shutil.which("java") or "java"


DEFAULT_JAVA = default_java()
SYNTHEA_VERSION = "v4.0.0"
JAR_SHA256 = "ed43c20ad40ba5c3bc724503a5af032715fe3c491620b766148e7c2361e6ecc1"

# Tables that become events in the replay stream.
EVENT_TABLES = ["conditions", "observations", "medications", "procedures", "encounters"]
# CSV files we do not need (billing / imaging); --all-tables keeps them.
EXCLUDED_CSV = ",".join(["patient_expenses.csv", "claims.csv", "claims_transactions.csv",
                         "payer_transitions.csv", "imaging_studies.csv"])


# Keep-patient filters (-k). A patient is kept only if, at the end of the
# simulation, one of these SNOMED conditions is active. Used for an *enriched*
# sub-population; the base population is generated without a filter.
KEEP_SETS = {
    # diseases that are thin in a plain population
    "rare": {
        "254637007": "Non-small cell lung cancer (disorder)",
        "254632001": "Small cell carcinoma of lung (disorder)",
        "254837009": "Malignant neoplasm of breast (disorder)",
        "363406005": "Malignant neoplasm of colon (disorder)",
        "109838007": "Overlapping malignant neoplasm of colon (disorder)",
        "93761005": "Primary malignant neoplasm of colon (disorder)",
        "94260004": "Metastatic malignant neoplasm to colon (disorder)",
        "185086009": "Chronic obstructive bronchitis (disorder)",
        "87433001": "Pulmonary emphysema (disorder)",
        "233678006": "Childhood asthma (disorder)",
        "195967001": "Asthma (disorder)",
    },
    "lung": {
        "254637007": "Non-small cell lung cancer (disorder)",
        "254632001": "Small cell carcinoma of lung (disorder)",
    },
}


def write_keep_module(name: str, path: Path) -> Path:
    codes = [{"system": "SNOMED-CT", "code": c, "display": d} for c, d in KEEP_SETS[name].items()]
    module = {
        "name": f"keep_{name}",
        "gmf_version": 2,
        "states": {
            "Initial": {
                "type": "Initial",
                "conditional_transition": [
                    {"transition": "Keep",
                     "condition": {"condition_type": "Or", "conditions": [
                         {"condition_type": "Active Condition", "codes": [c]} for c in codes]}},
                    {"transition": "Terminal"},
                ],
            },
            "Terminal": {"type": "Terminal"},
            "Keep": {"type": "Terminal"},
        },
    }
    path.write_text(json.dumps(module, indent=2), encoding="utf-8")
    return path


# --------------------------------------------------------------------------- generate
def synthea_args(a: argparse.Namespace, out: Path) -> list[str]:
    base = out.as_posix().rstrip("/") + "/"
    args = [
        "-s", str(a.seed), "-cs", str(a.seed),
        # Fix both dates, otherwise the simulation runs until the wall-clock "now"
        # and the output changes from day to day.
        "-r", a.ref_date,                      # anchor for years_of_history
        "-e", a.ref_date,                      # simulation end date
        "-p", str(a.population),
        "--exporter.baseDirectory=" + base,
        "--exporter.csv.export=true",
        "--exporter.csv.folder_per_run=false",
        "--exporter.csv.append_mode=false",
        "--exporter.fhir.export=false",
        "--exporter.hospital.fhir.export=false",
        "--exporter.practitioner.fhir.export=false",
        "--exporter.ccda.export=false",
        "--exporter.json.export=false",
        "--exporter.metadata.export=true",
        f"--exporter.years_of_history={a.history_years}",
        f"--generate.thread_pool_size={a.threads}",
        "--generate.log_patients.detail=simple",
    ]
    # Billing tables are >60% of the CSV bytes and are not used by the matcher.
    excluded = "patient_expenses.csv" if a.all_tables else EXCLUDED_CSV
    args.append("--exporter.csv.excluded_files=" + excluded)
    if a.ages:
        args += ["-a", a.ages]
    if a.gender:
        args += ["-g", a.gender]
    if a.only_alive:
        args.append("--generate.only_alive_patients=true")
    if a.keep:
        args += ["-k", str(Path(a.keep).resolve())]
    for extra in a.extra or []:
        args.append(extra)
    args.append(a.state)
    if a.city:
        args.append(a.city)
    return args


def cmd_generate(a: argparse.Namespace) -> None:
    import psutil

    out = (REPO / a.out).resolve() if not Path(a.out).is_absolute() else Path(a.out)
    if out.exists() and any(out.iterdir()):
        if not a.overwrite:
            sys.exit(f"{out} is not empty; use --overwrite")
        shutil.rmtree(out)
    out.mkdir(parents=True, exist_ok=True)
    if a.keep_focus:
        a.keep = str(write_keep_module(a.keep_focus, out / f"keep_{a.keep_focus}.json"))

    cmd =[a.java, f"-Xmx{a.xmx}", "-jar", str(JAR)] + synthea_args(a, out)
    print("running:", " ".join(f'"{c}"' if " " in c else c for c in cmd), flush=True)
    if a.dry_run:
        return

    log_path = out / "synthea.log"
    t0 = time.time()
    with open(log_path, "w", encoding="utf-8") as log:
        proc = subprocess.Popen(cmd, cwd=out, stdout=log, stderr=subprocess.STDOUT)
        ps = psutil.Process(proc.pid)
        cpu, peak_rss, samples = 0.0, 0, []
        while proc.poll() is None:
            try:
                ct = ps.cpu_times()
                cpu = ct.user + ct.system
                rss = ps.memory_info().rss
                peak_rss = max(peak_rss, rss)
                samples.append((round(time.time() - t0, 1), round(cpu, 1)))
            except psutil.Error:
                pass
            time.sleep(1.0)
    wall = time.time() - t0
    if proc.returncode != 0:
        sys.exit(f"synthea failed (exit {proc.returncode}); see {log_path}")

    csv_dir = out / "csv"
    tables = {}
    for f in sorted(csv_dir.glob("*.csv")):
        with open(f, "rb") as fh:
            rows = sum(1 for _ in fh) - 1
        tables[f.stem] = {"rows": rows, "bytes": f.stat().st_size}
    n_pat = tables.get("patients", {}).get("rows", 0)
    csv_bytes = sum(t["bytes"] for t in tables.values())
    events = sum(tables[t]["rows"] for t in EVENT_TABLES if t in tables)
    meta = {
        "synthea_version": SYNTHEA_VERSION,
        "jar_sha256": JAR_SHA256,
        "command": cmd,
        "requested_population": a.population,
        "patients_exported": n_pat,
        "wall_seconds": round(wall, 1),
        "cpu_seconds": round(cpu, 1),
        "avg_cores_busy": round(cpu / wall, 2) if wall else None,
        "peak_rss_mb": round(peak_rss / 2**20),
        "csv_bytes": csv_bytes,
        "csv_bytes_per_patient": round(csv_bytes / n_pat) if n_pat else None,
        "event_rows": events,
        "events_per_patient": round(events / n_pat, 1) if n_pat else None,
        "tables": tables,
        "cpu_samples": samples[:: max(1, len(samples) // 60)],
    }
    (out / "run_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(json.dumps({k: v for k, v in meta.items() if k not in ("tables", "cpu_samples", "command")}, indent=2))


# --------------------------------------------------------------------------- analyze
# Focus diseases, matched on the condition DESCRIPTION text (case-insensitive regex).
FOCUS = {
    "type2_diabetes": r"diabetes mellitus type 2|type 2 diabetes",
    "prediabetes": r"prediabetes",
    "hypertension": r"hypertension",
    "ckd": r"chronic kidney disease",
    "asthma": r"asthma",
    "copd": r"chronic obstructive|pulmonary emphysema",
    "lung_cancer": r"(?:lung|bronch).*(?:carcinoma|cancer|neoplasm)|(?:carcinoma|cancer|neoplasm).*(?:lung|bronch)",
    "breast_cancer": r"breast.*(?:carcinoma|cancer|neoplasm)|(?:carcinoma|cancer|neoplasm).*breast",
    "colorectal_cancer": r"(?:colon|rect|colorectal).*(?:carcinoma|cancer|neoplasm)"
                         r"|(?:carcinoma|cancer|neoplasm).*(?:colon|rect)",
}

# Codes the eligibility rules are likely to use: (table, code, label).
KEY_CODES = [
    ("observations", "4548-4", "HbA1c"),
    ("observations", "2339-0", "Glucose (blood)"),
    ("observations", "2345-7", "Glucose (serum/plasma)"),
    ("observations", "33914-3", "eGFR (MDRD)"),
    ("observations", "62238-1", "eGFR (CKD-EPI)"),
    ("observations", "98979-8", "eGFR (CKD-EPI 2021)"),
    ("observations", "38483-4", "Creatinine (blood)"),
    ("observations", "2160-0", "Creatinine (serum/plasma)"),
    ("observations", "14959-1", "Microalbumin/creatinine ratio"),
    ("observations", "9318-7", "Albumin/creatinine ratio"),
    ("observations", "8480-6", "Systolic BP"),
    ("observations", "8462-4", "Diastolic BP"),
    ("observations", "39156-5", "BMI"),
    ("observations", "2093-3", "Total cholesterol"),
    ("observations", "18262-6", "LDL (direct)"),
    ("observations", "2089-1", "LDL"),
    ("observations", "718-7", "Hemoglobin"),
    ("observations", "777-3", "Platelets"),
    ("observations", "6690-2", "WBC"),
    ("observations", "1742-6", "ALT"),
    ("observations", "1920-8", "AST"),
    ("observations", "1975-2", "Total bilirubin"),
    ("observations", "19926-5", "FEV1/FVC"),
    ("observations", "20150-9", "FEV1"),
    ("observations", "72166-2", "Tobacco smoking status"),
    ("observations", "85337-4", "Estrogen receptor"),
    ("observations", "85339-0", "Progesterone receptor"),
    ("observations", "48676-1", "HER2"),
    ("observations", "21908-9", "TNM stage group (clinical)"),
    ("observations", "21905-5", "Primary tumor T"),
    ("observations", "89247-1", "ECOG performance status"),
    ("observations", "2857-1", "PSA"),
    ("observations", "2039-6", "CEA"),
]


def _read(csv_dir: Path, name: str, cols=None):
    import pandas as pd
    return pd.read_csv(csv_dir / f"{name}.csv", usecols=cols, dtype=str, low_memory=False)


def _precision(series) -> dict:
    s = series.dropna().astype(str)
    if s.empty:
        return {"n": 0}
    has_t = s.str.contains("T").mean()
    sample = s.iloc[0]
    tvals = s[s.str.contains("T")]
    nonmidnight = (~tvals.str.contains(r"T00:00:00")).mean() if len(tvals) else 0.0
    nonzero_sec = (~tvals.str.contains(r":00Z$|:00$")).mean() if len(tvals) else 0.0
    return {
        "example": sample,
        "share_with_time": round(float(has_t), 4),
        "share_time_not_midnight": round(float(nonmidnight), 4),
        "share_seconds_not_zero": round(float(nonzero_sec), 4),
        "min": s.min(), "max": s.max(),
    }


def cmd_analyze(a: argparse.Namespace) -> None:
    import pandas as pd

    root = (REPO / a.dir).resolve() if not Path(a.dir).is_absolute() else Path(a.dir)
    csv_dir = root / "csv"
    vocab_dir = root / "vocab"
    vocab_dir.mkdir(exist_ok=True)
    rep: dict = {}

    pats = _read(csv_dir, "patients")
    n = len(pats)
    rep["patients"] = n
    rep["dead_patients"] = int(pats["DEATHDATE"].notna().sum())
    ref = pd.Timestamp(a.ref_date)
    bd = pd.to_datetime(pats["BIRTHDATE"])
    end = pd.to_datetime(pats["DEATHDATE"]).fillna(ref)
    age = (end - bd).dt.days / 365.25
    rep["age_at_ref_or_death"] = {q: round(float(age.quantile(q)), 1) for q in (0, .1, .25, .5, .75, .9, 1)}
    rep["age_bands"] = pd.cut(age, [0, 18, 40, 65, 200], right=False,
                              labels=["<18", "18-39", "40-64", "65+"]).value_counts().sort_index().to_dict()
    rep["gender"] = pats["GENDER"].value_counts().to_dict()

    # ---- time precision per table
    time_cols = {
        "patients": ["BIRTHDATE", "DEATHDATE"],
        "encounters": ["START", "STOP"],
        "conditions": ["START", "STOP"],
        "observations": ["DATE"],
        "medications": ["START", "STOP"],
        "procedures": ["START", "STOP"],
        "immunizations": ["DATE"],
        "allergies": ["START", "STOP"],
        "careplans": ["START", "STOP"],
        "devices": ["START", "STOP"],
        "imaging_studies": ["DATE"],
        "supplies": ["DATE"],
        "claims_transactions": ["FROMDATE"],
    }
    prec = {}
    for t, cols in time_cols.items():
        if not (csv_dir / f"{t}.csv").exists():
            continue
        df = _read(csv_dir, t, cols)
        prec[t] = {c: _precision(df[c]) for c in cols}
    rep["time_precision"] = prec

    # ---- per-patient event counts and history span
    ev_counts = {}
    first_last = []
    for t, dcol in [("conditions", "START"), ("observations", "DATE"), ("medications", "START"),
                    ("procedures", "START"), ("encounters", "START")]:
        df = _read(csv_dir, t, ["PATIENT", dcol])
        ev_counts[t] = df.groupby("PATIENT").size()
        d = pd.to_datetime(df[dcol].str.slice(0, 10), errors="coerce")
        first_last.append(pd.DataFrame({"PATIENT": df["PATIENT"], "d": d}))
    ev = pd.DataFrame(ev_counts).fillna(0)
    ev["total"] = ev.sum(axis=1)
    rep["events_per_patient"] = {
        "mean": {c: round(float(ev[c].sum() / n), 1) for c in ev.columns},
        "total_quantiles": {q: int(ev["total"].reindex(pats["Id"]).fillna(0).quantile(q))
                            for q in (0, .1, .5, .9, .99, 1)},
    }
    fl = pd.concat(first_last)
    span = fl.groupby("PATIENT")["d"].agg(["min", "max"])
    yrs = (span["max"] - span["min"]).dt.days / 365.25
    rep["record_span_years"] = {q: round(float(yrs.quantile(q)), 1) for q in (0, .1, .5, .9, 1)}
    rep["event_date_range"] = [str(fl["d"].min().date()), str(fl["d"].max().date())]
    by_year = fl["d"].dt.year.value_counts().sort_index()
    rep["events_by_year_tail"] = {int(k): int(v) for k, v in by_year.tail(15).items()}
    rep["events_before_ref_minus_history"] = int((fl["d"] < ref - pd.DateOffset(years=a.history_years)).sum())

    # ---- vocabularies
    vocab_spec = {
        "conditions": ("CODE", "DESCRIPTION", None),
        "observations": ("CODE", "DESCRIPTION", "TYPE"),
        "medications": ("CODE", "DESCRIPTION", None),
        "procedures": ("CODE", "DESCRIPTION", None),
        "encounters": ("CODE", "DESCRIPTION", "ENCOUNTERCLASS"),
        "immunizations": ("CODE", "DESCRIPTION", None),
        "allergies": ("CODE", "DESCRIPTION", "SYSTEM"),
        "careplans": ("CODE", "DESCRIPTION", None),
        "devices": ("CODE", "DESCRIPTION", None),
    }
    tabs = {}
    vocab_sizes = {}
    for t, (cc, dc, extra) in vocab_spec.items():
        cols = ["PATIENT", cc, dc] + ([extra] if extra else []) + (["UNITS"] if t == "observations" else [])
        if t in ("conditions", "medications", "procedures"):
            cols.append("SYSTEM") if "SYSTEM" in pd.read_csv(csv_dir / f"{t}.csv", nrows=0).columns else None
        df = _read(csv_dir, t, list(dict.fromkeys(cols)))
        tabs[t] = df
        keys = [c for c in [cc, dc, extra, "SYSTEM", "UNITS"] if c in df.columns]
        keys = list(dict.fromkeys(keys))
        g = df.groupby(keys, dropna=False).agg(rows=("PATIENT", "size"), patients=("PATIENT", "nunique")).reset_index()
        g = g.sort_values("rows", ascending=False)
        g["patient_share"] = (g["patients"] / n).round(4)
        g.to_csv(vocab_dir / f"{t}_vocab.csv", index=False)
        vocab_sizes[t] = {"distinct_codes": int(df[cc].nunique()), "rows": len(df)}
    rep["vocab_sizes"] = vocab_sizes
    top = []
    for t in ["conditions", "observations", "medications", "procedures"]:
        g = (tabs[t].groupby("CODE").agg(DESCRIPTION=("DESCRIPTION", "first"), rows=("PATIENT", "size"),
                                         patients=("PATIENT", "nunique"))
             .sort_values("rows", ascending=False).head(30).reset_index())
        g.insert(0, "table", t)
        g.insert(1, "rank", range(1, len(g) + 1))
        top.append(g)
    pd.concat(top).to_csv(vocab_dir / "top30_by_rows.csv", index=False)

    # ---- focus diseases
    cond = tabs["conditions"]
    obs = tabs["observations"]
    med = tabs["medications"]
    proc = tabs["procedures"]
    focus = {}
    for name, rx in FOCUS.items():
        m = cond["DESCRIPTION"].str.contains(rx, case=False, regex=True)
        sub = cond[m]
        pts = set(sub["PATIENT"])
        codes = sub.groupby(["CODE", "DESCRIPTION"]).PATIENT.nunique().sort_values(ascending=False)
        entry = {"patients": len(pts), "share": round(len(pts) / n, 4),
                 "codes": [{"code": c, "desc": d, "patients": int(v)} for (c, d), v in codes.items()]}
        if pts and name != "prediabetes":
            for label, df in [("top_meds", med), ("top_procs", proc), ("top_labs", obs)]:
                inn = df[df["PATIENT"].isin(pts)].groupby(["CODE", "DESCRIPTION"]).PATIENT.nunique()
                out_ = df[~df["PATIENT"].isin(pts)].groupby(["CODE", "DESCRIPTION"]).PATIENT.nunique()
                r = pd.DataFrame({"in": inn / len(pts), "out": (out_ / max(1, n - len(pts)))}).fillna(0)
                r["lift"] = (r["in"] + 1e-3) / (r["out"] + 1e-3)
                r = r[(r["in"] >= 0.2) & (r["lift"] >= 2)].sort_values(["lift", "in"], ascending=False).head(12)
                entry[label] = [{"code": c, "desc": d, "share_in_cohort": round(float(x["in"]), 3),
                                 "lift": round(float(x["lift"]), 1)} for (c, d), x in r.iterrows()]
        focus[name] = entry
    rep["focus_diseases"] = focus

    # ---- key codes
    key = []
    for t, code, label in KEY_CODES:
        df = tabs[t]
        s = df[df["CODE"] == code]
        key.append({"table": t, "code": code, "label": label, "rows": len(s),
                    "patients": int(s["PATIENT"].nunique()),
                    "units": sorted(s["UNITS"].dropna().unique().tolist())[:3] if "UNITS" in s else None})
    rep["key_codes"] = key

    # drugs of interest by description keyword
    drugs = {}
    for kw in ["metformin", "insulin", "glipizide", "sitagliptin", "liraglutide", "semaglutide", "empagliflozin",
               "canagliflozin", "dapagliflozin", "lisinopril", "losartan", "amlodipine", "hydrochlorothiazide",
               "albuterol", "fluticasone", "budesonide", "tiotropium", "salmeterol", "prednisone",
               "cisplatin", "carboplatin", "paclitaxel", "docetaxel", "pemetrexed", "pembrolizumab", "nivolumab",
               "osimertinib", "tamoxifen", "anastrozole", "letrozole", "trastuzumab", "doxorubicin",
               "cyclophosphamide", "fluorouracil", "oxaliplatin", "leucovorin", "irinotecan", "bevacizumab",
               "capecitabine", "atorvastatin", "simvastatin", "epoetin", "warfarin", "clopidogrel"]:
        s = med[med["DESCRIPTION"].str.contains(kw, case=False)]
        drugs[kw] = {"codes": int(s["CODE"].nunique()), "patients": int(s["PATIENT"].nunique()), "rows": len(s)}
    rep["drugs_of_interest"] = drugs

    (root / "profile.json").write_text(json.dumps(rep, indent=2, default=str), encoding="utf-8")
    print(f"wrote {root / 'profile.json'} and {vocab_dir}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("generate", help="run Synthea")
    g.add_argument("-p", "--population", type=int, default=1000, help="number of living patients to generate")
    g.add_argument("--out", default="data/synthea/pilot_1000")
    g.add_argument("--seed", type=int, default=6893)
    g.add_argument("--ref-date", default="20261101", help="Synthea reference date (simulation end), YYYYMMDD")
    g.add_argument("--history-years", type=int, default=10, help="exporter.years_of_history (0 = full life)")
    g.add_argument("--ages", default=None,
                   help="age range, e.g. 18-90 (default: Synthea's census-based age mix; "
                        "note -a draws ages uniformly in the range)")
    g.add_argument("--gender", default=None, choices=["M", "F"])
    g.add_argument("--all-tables", action="store_true", help="also export claims/imaging CSVs")
    g.add_argument("--state", default="Massachusetts")
    g.add_argument("--city", default=None)
    g.add_argument("--threads", type=int, default=-1, help="-1 = all cores")
    g.add_argument("--xmx", default="8g")
    g.add_argument("--keep", default=None, help="keep-patients JSON module (-k)")
    g.add_argument("--keep-focus", choices=sorted(KEEP_SETS), default=None,
                   help="write and use a built-in keep module (enriched sub-population)")
    g.add_argument("--only-alive", action="store_true")
    g.add_argument("--extra", nargs="*", help="extra --key=value Synthea settings")
    g.add_argument("--java", default=DEFAULT_JAVA)
    g.add_argument("--overwrite", action="store_true")
    g.add_argument("--dry-run", action="store_true")
    g.set_defaults(func=cmd_generate)

    an = sub.add_parser("analyze", help="profile a generated population")
    an.add_argument("dir")
    an.add_argument("--ref-date", default="20261101")
    an.add_argument("--history-years", type=int, default=10)
    an.set_defaults(func=cmd_analyze)

    a = p.parse_args()
    a.func(a)


if __name__ == "__main__":
    main()
