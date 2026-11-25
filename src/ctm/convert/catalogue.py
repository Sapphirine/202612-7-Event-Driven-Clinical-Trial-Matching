"""Grounding catalogue: the concepts the LLM is allowed to reference.

Built by code from the patient code vocabulary (``data/processed/vocab``) and,
for labs, a profile of the units and text values that actually occur in the
events. The LLM sees one short line per entry (``C12 Type 2 diabetes ...``) and
writes ``"ref": "C12"`` in its expression; :mod:`ctm.convert.expand` replaces
the reference with the entry's ``SYSTEM:code`` list. So a rule can never contain
a code that does not exist in our data.

Entry kinds and id prefixes:

* ``C`` conditions: hand-made groups (one disease = several codes, e.g. the type 2
  diabetes family, CKD any stage, any malignancy) plus one entry per remaining
  clinically meaningful SNOMED code (social findings and dental codes dropped).
* ``L`` labs / observations: one entry per LOINC code (a few same-analyte pairs
  merged), with the unit(s) seen in the data, p1-p99 range, and for text-valued
  observations the exact allowed values.
* ``M`` medications: one entry per ingredient (expands to every product code
  containing it) plus drug classes defined as ingredient lists (only the
  members present in our data).
* ``P`` procedures: hand-made groups plus one entry per remaining clinical SNOMED
  procedure (administrative / education / referral / screening codes dropped).

Ids are assigned in a deterministic order, so rebuilding from the same
vocabulary gives the same ids.
"""
from __future__ import annotations

import json
import re
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Iterable

import pandas as pd

KIND_PREFIX = {"cond": "C", "lab": "L", "med": "M", "proc": "P", "enc": "E"}
TYPE_KIND = {"condition": "cond", "lab": "lab", "medication": "med", "procedure": "proc", "encounter": "enc"}


@dataclass
class Entry:
    id: str
    kind: str                      # cond / lab / med / proc
    name: str
    codes: tuple[str, ...]         # SYSTEM:code, sorted
    note: str | None = None
    n_patients: int = 0
    # labs only
    units: tuple[str, ...] = ()
    value_type: str | None = None  # numeric / text
    p1: float | None = None
    p50: float | None = None
    p99: float | None = None
    text_values: tuple[str, ...] = ()
    # medication classes only
    members: tuple[str, ...] = ()

    def line(self, style: str = "v2") -> str:
        """The one-line form shown to the LLM."""
        if self.kind == "lab":
            if self.value_type == "text":
                vals = " | ".join(f'"{v}"' for v in self.text_values)
                s = f"{self.id} {self.name} [text] values: {vals}"
            else:
                rng = ""
                if self.p1 is not None and self.p99 is not None:
                    word = "range" if style == "v2" else "seen in our data"
                    rng = f" {word} {_fmt(self.p1)}-{_fmt(self.p99)}"
                s = f"{self.id} {self.name} [{self.units[0] if self.units else '-'}]{rng}"
        elif self.kind == "med" and self.members:
            s = f"{self.id} {self.name}: {', '.join(self.members)}"
        else:
            s = f"{self.id} {self.name}"
        if self.note:
            s += f" -- {self.note}"
        return s


def _fmt(x: float) -> str:
    if x is None:
        return "?"
    if abs(x) >= 100:
        return f"{x:.0f}"
    if abs(x) >= 10:
        return f"{x:.1f}".rstrip("0").rstrip(".")
    return f"{x:.2f}".rstrip("0").rstrip(".")


@dataclass
class Catalogue:
    entries: dict[str, Entry] = field(default_factory=dict)
    version: str = "cat-v1"

    def __getitem__(self, ref: str) -> Entry:
        return self.entries[ref]

    def __contains__(self, ref: str) -> bool:
        return ref in self.entries

    def find(self, kind: str, name_prefix: str) -> str:
        """Id of the first entry of this kind whose name starts with name_prefix (case-insensitive)."""
        for e in self.entries.values():
            if e.kind == kind and e.name.lower().startswith(name_prefix.lower()):
                return e.id
        raise KeyError(name_prefix)

    def by_kind(self, kind: str) -> list[Entry]:
        return [e for e in self.entries.values() if e.kind == kind]

    def render(self, style: str = "v2") -> str:
        """The catalogue text that goes into the cached prompt prefix.

        ``style="v3"`` (converter v3) labels the p1-p99 value range "seen in our data" and says in the
        lab heading that it is not a clinical reference range (v2 wrote "range", which the model read as
        a normal range three times in the v2 pilot). ``"v2"`` reproduces the earlier prompts exactly."""
        lab_note = ("" if style == "v2" else
                    "; 'seen in our data a-b' = 1st-99th percentile of the values in OUR synthetic patients, NOT a "
                    "clinical reference range: never use it as a normal limit, LLN or ULN")
        heads = {
            "cond": "CONDITIONS (use with type \"condition\")",
            "lab": "LABS AND OBSERVATIONS (use with type \"lab\"; [unit] is the unit of min/max; [text] entries take text_in with the exact values listed" + lab_note + ")",
            "med": "MEDICATIONS (use with type \"medication\"; an ingredient entry covers every product containing it; CLASS entries list their members present in our data)",
            "proc": "PROCEDURES (use with type \"procedure\")",
            "enc": "ENCOUNTERS / VISIT TYPES (use with type \"encounter\"; one record per visit)",
        }
        out = []
        for kind in ("cond", "lab", "med", "proc", "enc"):
            if not self.by_kind(kind):
                continue
            out.append(f"## {heads[kind]}")
            out.extend(e.line(style) for e in self.by_kind(kind))
            out.append("")
        return "\n".join(out).rstrip() + "\n"

    def to_json(self) -> str:
        return json.dumps({"version": self.version, "entries": [asdict(e) for e in self.entries.values()]},
                          ensure_ascii=False, indent=1)

    @classmethod
    def from_json(cls, s: str) -> "Catalogue":
        d = json.loads(s)
        cat = cls(version=d.get("version", "cat-v1"))
        for e in d["entries"]:
            for k in ("codes", "units", "text_values", "members"):
                e[k] = tuple(e.get(k) or ())
            cat.entries[e["id"]] = Entry(**e)
        return cat

    def save(self, path: Path) -> None:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_text(self.to_json(), encoding="utf-8")

    @classmethod
    def load(cls, path: Path) -> "Catalogue":
        return cls.from_json(Path(path).read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# Conditions
# ---------------------------------------------------------------------------

# Groups: (name, selector, note). The selector is either a list of SNOMED codes,
# or a callable-free dict {"focus": name} / {"icd_prefix": (...)} / {"snomed_re": regex}.
COND_GROUPS: list[tuple[str, dict, str | None]] = [
    ("Type 2 diabetes mellitus (any T2DM code, incl. diabetic kidney disease, retinopathy, neuropathy)",
     {"focus": "type2_diabetes"}, None),
    ("Diabetes mellitus, any type (T2DM family + cystic-fibrosis-related diabetes; no type 1 diabetes in our data)",
     {"focus": "type2_diabetes", "snomed": ["427089005"]}, None),
    ("Diabetic kidney disease (nephropathy / microalbuminuria / proteinuria due to diabetes)",
     {"snomed": ["127013003", "90781000119102", "157141000119108"]}, None),
    ("Diabetic retinopathy (any)",
     {"snomed": ["1551000119108", "1501000119109", "97331000119101", "60951000119105"]}, None),
    ("Hypertension (essential)", {"focus": "hypertension"}, None),
    ("Chronic kidney disease, any stage incl. end-stage", {"focus": "ckd"},
     "stage codes are replaced over time; one code per stage below"),
    ("Chronic kidney disease stage 3, 4 or end-stage", {"snomed": ["433144002", "431857002", "46177005"]}, None),
    ("Asthma (any)", {"focus": "asthma"}, None),
    ("COPD (emphysema or chronic obstructive bronchitis)", {"focus": "copd"}, None),
    ("Myocardial infarction, acute event codes (STEMI, NSTEMI, MI)",
     {"snomed": ["22298006", "401314000", "401303003", "129574000"]},
     "use with state ever + lookback_days for 'MI within N months'"),
    ("Coronary artery disease / ischemic heart disease (incl. MI codes and history-of-MI/CABG situations)",
     {"snomed": ["414545008", "22298006", "401314000", "401303003", "129574000", "399211009", "399261000", "4557003"]},
     None),
    ("Heart failure (any)", {"snomed": ["88805009", "84114007"]}, None),
    ("Stroke (cerebrovascular accident)", {"snomed": ["230690007"]}, "no TIA code in our data"),
    ("Venous thromboembolism (DVT or pulmonary embolism)", {"snomed": ["132281000119108", "706870000"]}, None),
    ("Heart valve disease (any stenosis/regurgitation)",
     {"snomed_re": r"valve (stenosis|regurgitation)"}, None),
    ("Breast cancer (malignant)", {"focus": "breast_cancer"}, None),
    ("Colorectal cancer (malignant, incl. metastatic to colon)", {"focus": "colorectal_cancer"}, None),
    ("Lung cancer (malignant, NSCLC or SCLC)", {"focus": "lung_cancer"}, None),
    ("Prostate cancer", {"snomed": ["92691004", "94503003"], "icd_prefix": ["C61"]},
     "126906006 'Neoplasm of prostate' is listed separately"),
    ("Head and neck / oral cavity cancer (ICD-10 C00-C14, C30-C32, C41.0-C41.1, C76.0, C77.0)",
     {"icd_prefix": ["C0", "C10", "C11", "C12", "C13", "C14", "C30", "C31", "C32", "C41.0", "C41.1", "C76.0", "C77.0"]},
     None),
    ("Leukemia (any)", {"snomed": ["93143009", "91861009"]}, None),
    ("Multiple myeloma", {"snomed": ["109989006"], "icd_prefix": ["C90"]}, None),
    ("Any malignant neoplasm / cancer (all cancer codes in our data, any site)", {"any_cancer": True},
     "for 'history of malignancy'; no non-melanoma skin cancer distinction except ICD C44"),
    ("Pregnancy, currently (normal pregnancy finding; active from conception record until delivery)",
     {"snomed": ["72892002"]}, "use state active for 'pregnant'"),
    ("Pregnancy complications (pre-eclampsia, eclampsia, ectopic, complication of pregnancy, high-risk pregnancy)",
     {"snomed": ["398254007", "198992004", "79586000", "609496007", "47200007"]}, None),
    ("Obesity finding (BMI 30+ or 40+ recorded as a diagnosis; never resolves)",
     {"snomed": ["162864005", "408512008"]}, "prefer the BMI lab for BMI thresholds"),
    ("Dyslipidemia (hyperlipidemia or hypertriglyceridemia)", {"snomed": ["55822004", "302870006"]}, None),
    ("Major depression (any)", {"snomed": ["370143000", "36923009"]}, None),
    ("Drug abuse / substance use disorder (drug misuse, dependent drug abuse, opioid abuse)",
     {"snomed": ["6525002", "361055000", "5602001"]}, None),
    ("Alcohol use disorder (alcoholism or unhealthy alcohol drinking)", {"snomed": ["7200002", "10939881000119105"]},
     None),
    ("HIV infection or AIDS", {"snomed": ["86406008", "62479008"]}, None),
    ("Chronic viral hepatitis (B or C)", {"snomed": ["61977001", "128302006"]}, None),
    ("Kidney transplant recipient (history of renal transplant)", {"snomed": ["161665007"]}, None),
    ("Epilepsy or seizure disorder", {"snomed": ["84757009", "128613002"]}, None),
    ("Dementia / Alzheimer's disease", {"snomed": ["26929004", "230265002"]}, None),
    ("Sleep apnea (any)", {"snomed": ["78275009", "73430006"]}, None),
    ("Sepsis / septic shock (any)", {"snomed_re": r"^(sepsis|septic shock)"}, None),
    ("Cystic fibrosis (any CF code)", {"snomed_re": r"cystic fibrosis"}, None),
]

# SNOMED condition codes left out of the singleton list (social determinants, admin, dental).
_COND_DROP_RE = re.compile(
    r"employment|education|labor force|social|criminal|violence|intimate partner|housing|transport|refugee"
    r"|military|unemployed|migrant|risk activity|medication review|^stress \(|received higher|primary school"
    r"|high school|homeless|died in hospice|sterilization requested|"
    r"dental|tooth|teeth|gingiv|periodont|caries|molar|enamel|dentin|pulp|attrition|malocclusion|restoration"
    r"|restorative|occlus|salivat|eruption|teething|alveolitis|accretion|osseointegration|dental arch"
    r"|laceration|sprain|whiplash|injury of (neck|knee|tendon|medial|anterior)|tear of meniscus|rupture of patellar"
    r"|bullet|gunshot|burn|concussion|dislocation|fracture of (forearm|clavicle|ankle|rib|mandible)|fracture subluxation"
    r"|^(fever|cough|chill|nausea|vomiting|headache|fatigue|sore throat|nasal congestion|muscle pain|joint pain|pain"
    r"|sputum finding|wheezing|dyspnea|respiratory distress|loss of taste|constipation|diarrhea|protracted diarrhea"
    r"|dribbling|unable to swallow|passive conjunctival|spasticity|poor muscle tone) "
    r"|abnormal findings diagnostic imaging|suspected disease caused by",
    re.I,
)
_COND_KEEP_TAGS = {"disorder", "finding", "situation"}


def _cond_group_codes(sel: dict, cond: pd.DataFrame) -> list[str]:
    codes: set[str] = set()
    if "focus" in sel:
        f = cond[cond["focus"].fillna("").str.contains(sel["focus"], regex=False)]
        codes |= {f"{r.system}:{r.code}" for r in f.itertuples()}
    if "snomed" in sel:
        have = set(cond.loc[cond.system == "SNOMED", "code"])
        codes |= {f"SNOMED:{c}" for c in sel["snomed"] if c in have}
    if "icd_prefix" in sel:
        icd = cond[cond.system == "ICD10"]
        for p in sel["icd_prefix"]:
            codes |= {f"ICD10:{c}" for c in icd.code if c.startswith(p)}
    if "snomed_re" in sel:
        s = cond[(cond.system == "SNOMED") & cond.display.str.contains(sel["snomed_re"].replace("(", "(?:"), case=False, regex=True)]
        codes |= {f"SNOMED:{c}" for c in s.code}
    if sel.get("any_cancer"):
        s = cond[(cond.system == "SNOMED") & cond.display.str.contains(
            r"malignant|carcinoma|leukemia|myeloma|lymphoma|cancer", case=False, regex=True)
            & ~cond.display.str.contains(r"suspected|in situ|history", case=False, regex=True)]
        codes |= {f"SNOMED:{c}" for c in s.code}
        icd = cond[(cond.system == "ICD10") & cond.code.str.match(r"^C\d")]
        codes |= {f"ICD10:{c}" for c in icd.code}
    return sorted(codes)


def _clean_display(d: str) -> str:
    d = re.sub(r"\s+", " ", d).strip()
    return re.sub(r" \((disorder|procedure)\)$", "", d)


# ---------------------------------------------------------------------------
# Labs
# ---------------------------------------------------------------------------

# Codes dropped: social / demographic questionnaires, addresses, admin.
_LAB_DROP = {
    "71802-3", "32624-9", "54899-0", "56051-6", "56799-0", "63512-8", "63586-2", "67875-5", "76437-3", "76501-6",
    "82589-3", "93026-3", "93027-1", "93028-9", "93029-7", "93030-5", "93031-3", "93033-9", "93034-7", "93035-4",
    "93038-8", "69453-9", "29554-3", "X9999-1", "X9999-2", "63513-6", "76690-7", "28245-9", "75636-1", "70006-2",
    "46240-8", "DALY", "QALY", "QOLS", "75443-2", "84215-3", "79818-1", "79819-9", "59557-9", "44667-4",
    "413077008", "413078003", "271605009", "71425-3",
}
_LAB_DROP_PREFIX = ("99999-",)  # opioid use disorder questionnaire items
_LAB_DROP_RE = re.compile(
    r"VR-12|VR-36|KOOS|PROMIS|RNA \[Presence\] in Respiratory|DNA \[Presence\] in Respiratory|Ag \[Presence\] in Upper"
    r"|Urine sediment|of Urine$|Appearance of Urine|eczema|pain has interfered|Head Occipital|Weight-for-length"
    r"|Per age and sex|KCCQ|Cobb angle|Risser|Fall risk|PHQ-2|HARK|Activated clotting|Ventilator|Lymph nodes with"
    r"|Polyp size|Tumor marker|Capillary refill|by Palpation|Exercise stress|Toxoplasma|Symptom|Physical findings"
    r"|US Guidance|Response to cancer|Weight difference|Venous blood|Platelet distribution|Platelet \[Entitic"
    r"|MCH |MCHC|DistWidth|Specific gravity|pH of Urine|Bilirubin.total \[(Presence|Mass/volume)\] in Urine"
    r"|Pain severity in the past|Pain severity - Reported|Gram positive|Bacteria identified|Size.maximum dimension"
    r"|Modified for Teens|Anion gap|Erythrocytes \[#/volume\] in Blood$|MCV \[Entitic mean volume\] in Red Blood Cells$"
    r"|Objective assessment of cardiovascular|Lactate dehydrogenase|Globulin|Iron binding|Interleukin",
    re.I)

# Same analyte measured under two codes (serum vs blood): one entry.
LAB_GROUPS: list[tuple[str, list[str]]] = [
    ("Creatinine, serum/blood", ["38483-4", "2160-0"]),
    ("Glucose, serum/blood", ["2339-0", "2345-7"]),
    ("Sodium, serum/blood", ["2947-0", "2951-2"]),
    ("Potassium, serum/blood", ["6298-4", "2823-3"]),
    ("Chloride, serum/blood", ["2069-3", "2075-0"]),
    ("Carbon dioxide total (bicarbonate), serum/blood", ["20565-8", "2028-9"]),
    ("Urea nitrogen (BUN), serum/blood", ["6299-2", "3094-0"]),
    ("Calcium, serum/blood", ["49765-1", "17861-6"]),
    ("Bilirubin total, serum/blood", ["1975-2", "42719-5"]),
    ("Hematocrit", ["4544-3", "20570-8"]),
    ("Magnesium, serum/blood", ["19123-9", "21377-7"]),
    ("Platelets count", ["777-3", "26515-7"]),
    ("Leukocytes (white blood cell) count", ["6690-2", "26464-8"]),
    ("Allergen-specific IgE, any of 15 common allergens (dust mite, cat, ragweed, mold, foods, latex, bee)",
     ["6075-6", "6082-2", "6085-5", "6095-4", "6106-9", "6158-0", "6189-5", "6206-7", "6246-3", "6248-9",
      "6273-7", "6276-0", "6833-8", "6844-5", "7258-7"]),
]

# Units considered the same quantity (case-insensitive groups). A code whose data
# has several units only keeps those in the same group as its dominant unit.
_UNIT_EQUIV = [
    {"u/l", "[iu]/l"},
    {"ph", "[ph]"},
    {"pg/ml", "ng/l"},
    {"ml/min/{1.73_m2}", "ml/min"},   # eGFR in Synthea: same MDRD value, two spellings
    {"10*3/ul", "k/ul"},
    {"{nominal}", "{presence}"},
]

# Friendlier names for frequently used labs (the vocabulary display is kept otherwise).
LAB_NAMES = {
    "4548-4": "Hemoglobin A1c (HbA1c)",
    "33914-3": "eGFR (MDRD; no CKD-EPI code in our data)",
    "39156-5": "Body mass index (BMI)",
    "8480-6": "Systolic blood pressure",
    "8462-4": "Diastolic blood pressure",
    "14959-1": "Urine albumin/creatinine ratio (UACR, microalbumin/creatinine)",
    "18262-6": "LDL cholesterol",
    "2085-9": "HDL cholesterol",
    "2093-3": "Total cholesterol",
    "2571-8": "Triglycerides",
    "718-7": "Hemoglobin, blood",
    "1742-6": "ALT (alanine aminotransferase)",
    "1920-8": "AST (aspartate aminotransferase)",
    "6768-6": "Alkaline phosphatase",
    "1751-7": "Albumin, serum",
    "19926-5": "FEV1/FVC ratio (no absolute FEV1 or % predicted in our data)",
    "10230-1": "Left ventricular ejection fraction (LVEF)",
    "72166-2": "Tobacco smoking status (latest value = current status)",
    "82810-3": "Pregnancy status observation (only value recorded is Pregnant)",
    "2106-3": "hCG pregnancy test, urine",
    "6301-6": "INR",
    "3016-3": "TSH (thyrotropin)",
    "2857-1": "PSA (prostate specific antigen)",
    "33762-6": "NT-proBNP",
    "89579-7": "Troponin I, high sensitivity",
    "88020-3": "NYHA functional class",
    "21908-9": "Cancer stage group (clinical)",
    "21905-5": "Cancer primary tumor T category (clinical)",
    "21906-3": "Cancer regional lymph node N category (clinical)",
    "21907-1": "Cancer distant metastasis M category (clinical)",
    "85337-4": "Estrogen receptor (ER), breast cancer",
    "85339-0": "Progesterone receptor (PR), breast cancer",
    "85319-2": "HER2 by immunohistochemistry, breast cancer",
    "85318-4": "HER2 (ERBB2) gene amplification by FISH, breast cancer",
    "44261-6": "PHQ-9 depression score",
    "70274-6": "GAD-7 anxiety score",
    "72106-8": "MMSE score",
    "75626-2": "AUDIT-C alcohol score",
    "82667-7": "DAST-10 drug abuse score",
    "8310-5": "Body temperature",
    "8867-4": "Heart rate",
    "9279-1": "Respiratory rate",
    "29463-7": "Body weight",
    "8302-2": "Body height",
    "2708-6": "Oxygen saturation, arterial",
    "24467-3": "CD4 count",
    "20447-9": "HIV-1 viral load",
    "7917-8": "HIV-1 antibody",
    "55277-8": "HIV status",
}

# Single-unit overrides where the data mixes different quantities under one code.
_LAB_UNIT_OVERRIDE = {"788-0": ("fL",), "10834-0": ("g/L",), "8310-5": ("Cel",)}


def _unit_group(u: str) -> set[str]:
    k = u.strip().lower()
    for g in _UNIT_EQUIV:
        if k in g:
            return g
    return {k}


def lab_profile_from_events(events_dir: Path) -> dict[str, dict]:
    """Per observation code: units with counts and text values with counts (scans the events)."""
    import pyarrow.compute as pc
    import pyarrow.dataset as ds

    d = ds.dataset(str(events_dir), format="parquet", partitioning="hive")
    t = d.to_table(columns=["code", "value_text", "unit"], filter=(pc.field("kind") == "observation"))
    prof: dict[str, dict] = defaultdict(lambda: {"units": {}, "texts": {}})
    for r in t.group_by(["code", "unit"]).aggregate([([], "count_all")]).to_pylist():
        if r["unit"] is not None:
            prof[r["code"]]["units"][r["unit"]] = r["count_all"]
    tt = t.filter(pc.is_valid(t["value_text"]))
    for r in tt.group_by(["code", "value_text"]).aggregate([([], "count_all")]).to_pylist():
        prof[r["code"]]["texts"][r["value_text"]] = r["count_all"]
    return dict(prof)


def _lab_units(codes: Iterable[str], profile: dict, vocab_unit: dict[str, str]) -> tuple[str, ...]:
    counts: dict[str, int] = defaultdict(int)
    for c in codes:
        if c in _LAB_UNIT_OVERRIDE:
            return _LAB_UNIT_OVERRIDE[c]
        for u, n in (profile.get(c, {}).get("units") or {}).items():
            counts[u] += n
        if not counts and isinstance(vocab_unit.get(c), str):
            counts[vocab_unit[c]] += 1
    if not counts:
        return ()
    dom = max(counts, key=lambda u: (counts[u], u))
    grp = _unit_group(dom)
    keep = [u for u in sorted(counts, key=lambda u: -counts[u]) if u.strip().lower() in grp]
    return tuple(keep)


def _short_lab(d: str) -> str:
    d = _clean_display(d)
    d = re.sub(r"\[(Mass|Moles|Units|Enzymatic activity|Entitic mean volume|Entitic mass|#|Presence|Volume Fraction"
               r"|Mass Fraction|Mass Ratio|Entitic Mass)/?(volume|area)?\]\s*", "", d)
    d = re.sub(r"\s+(in|by)\s+(Serum or Plasma|Blood|Platelet poor plasma)(\s+by\s+.*)?$", "", d)
    d = {"Protein": "Total protein, serum", "Erythrocytes": "Erythrocytes (red blood cell) count"}.get(d, d)
    d = re.sub(r"\s+by\s+(Automated count|Test strip|Coagulation assay|Immunoassay.*|NAA.*|Immune stain|"
               r"Screen method|calculation|Ophthalmoscopy|Light microscopy|Lactate to pyruvate reaction)", "", d)
    d = d.replace("Natriuretic peptide.B prohormone N-Terminal", "NT-proBNP")
    return re.sub(r"\s+", " ", d).strip()


# ---------------------------------------------------------------------------
# Medications
# ---------------------------------------------------------------------------

# name -> (ingredient matcher list, optional display regex the product must match)
MED_CLASSES: list[tuple[str, list[str], str | None]] = [
    ("CLASS insulin (any insulin)", ["insulin*"], None),
    ("CLASS GLP-1 receptor agonist", ["liraglutide", "semaglutide", "dulaglutide", "exenatide", "tirzepatide"], None),
    ("CLASS SGLT2 inhibitor", ["empagliflozin", "dapagliflozin", "canagliflozin", "ertugliflozin"], None),
    ("CLASS DPP-4 inhibitor", ["sitagliptin", "linagliptin", "saxagliptin", "alogliptin"], None),
    ("CLASS sulfonylurea", ["glipizide", "glyburide", "glimepiride", "gliclazide"], None),
    ("CLASS any glucose-lowering drug", ["insulin*", "metformin", "liraglutide", "semaglutide", "dulaglutide",
                                          "empagliflozin", "dapagliflozin", "sitagliptin", "glipizide", "glyburide",
                                          "glimepiride", "pioglitazone"], None),
    ("CLASS statin", ["simvastatin", "atorvastatin", "pravastatin", "rosuvastatin", "lovastatin", "pitavastatin"],
     None),
    ("CLASS ACE inhibitor", ["lisinopril", "ramipril", "enalapril", "benazepril", "quinapril", "captopril"], None),
    ("CLASS angiotensin receptor blocker (ARB, incl. sacubitril/valsartan)",
     ["losartan", "valsartan", "irbesartan", "telmisartan", "olmesartan", "candesartan"], None),
    ("CLASS ACE inhibitor or ARB (RAAS blocker)",
     ["lisinopril", "ramipril", "enalapril", "benazepril", "quinapril", "captopril", "losartan", "valsartan",
      "irbesartan", "telmisartan", "olmesartan", "candesartan"], None),
    ("CLASS beta blocker", ["metoprolol", "atenolol", "carvedilol", "propranolol", "bisoprolol", "nebivolol",
                            "labetalol"], None),
    ("CLASS calcium channel blocker", ["amlodipine", "verapamil", "diltiazem", "nifedipine"], None),
    ("CLASS thiazide diuretic", ["hydrochlorothiazide", "chlorthalidone"], None),
    ("CLASS loop diuretic", ["furosemide", "bumetanide", "torsemide"], None),
    ("CLASS any antihypertensive", ["lisinopril", "ramipril", "enalapril", "benazepril", "quinapril", "losartan",
                                    "valsartan", "irbesartan", "telmisartan", "olmesartan", "metoprolol", "atenolol",
                                    "carvedilol", "propranolol", "bisoprolol", "nebivolol", "labetalol", "amlodipine",
                                    "verapamil", "hydrochlorothiazide", "chlorthalidone", "furosemide"], None),
    ("CLASS anticoagulant", ["warfarin", "heparin", "enoxaparin", "fondaparinux", "bivalirudin", "apixaban",
                             "rivaroxaban", "dabigatran", "edoxaban"], None),
    ("CLASS oral anticoagulant", ["warfarin", "apixaban", "rivaroxaban", "dabigatran", "edoxaban"], None),
    ("CLASS antiplatelet (incl. aspirin)", ["clopidogrel", "prasugrel", "ticagrelor", "aspirin", "eptifibatide",
                                            "tirofiban"], None),
    ("CLASS P2Y12 inhibitor", ["clopidogrel", "prasugrel", "ticagrelor"], None),
    ("CLASS systemic corticosteroid (oral/injected)", ["prednisone", "prednisolone", "methylprednisolone",
                                                       "dexamethasone", "hydrocortisone"],
     r"oral|inject|intraven"),
    ("CLASS inhaled corticosteroid", ["fluticasone", "budesonide", "beclomethasone", "mometasone"], r"inhal"),
    ("CLASS short-acting beta agonist (SABA)", ["albuterol", "levalbuterol"], None),
    ("CLASS long-acting beta agonist (LABA)", ["salmeterol", "formoterol", "vilanterol"], None),
    ("CLASS opioid", ["hydrocodone", "oxycodone", "morphine", "fentanyl", "tramadol", "codeine", "meperidine",
                      "buprenorphine", "methadone", "remifentanil", "sufentanil", "alfentanil"], None),
    ("CLASS NSAID (non-aspirin)", ["ibuprofen", "naproxen", "celecoxib", "diclofenac"], None),
    ("CLASS hormonal contraceptive", ["ethinyl estradiol", "levonorgestrel", "norethindrone", "etonogestrel",
                                      "medroxyprogesterone", "drospirenone", "norgestimate", "norelgestromin",
                                      "dienogest", "mestranol", "norethynodrel"], None),
    ("CLASS cytotoxic chemotherapy", ["paclitaxel", "cisplatin", "oxaliplatin", "docetaxel", "etoposide",
                                      "epirubicin", "doxorubicin", "cyclophosphamide", "carboplatin",
                                      "fluorouracil", "pemetrexed", "gemcitabine", "irinotecan", "capecitabine"],
     None),
    ("CLASS HER2-targeted therapy", ["trastuzumab", "ado-trastuzumab emtansine", "lapatinib", "neratinib",
                                     "pertuzumab"], None),
    ("CLASS CDK4/6 inhibitor", ["abemaciclib", "ribociclib", "palbociclib"], None),
    ("CLASS endocrine therapy for breast cancer", ["tamoxifen", "anastrozole", "letrozole", "exemestane",
                                                   "fulvestrant"], None),
    ("CLASS aromatase inhibitor", ["anastrozole", "letrozole", "exemestane"], None),
    ("CLASS immune checkpoint inhibitor", ["pembrolizumab", "nivolumab", "atezolizumab", "durvalumab",
                                           "ipilimumab"], None),
    ("CLASS EGFR tyrosine kinase inhibitor", ["osimertinib", "erlotinib", "gefitinib", "afatinib"], None),
    ("CLASS anti-VEGF (bevacizumab)", ["bevacizumab", "ramucirumab"], None),
    ("CLASS immunosuppressant / transplant drug", ["tacrolimus", "cyclosporine", "mycophenolate", "azathioprine",
                                                    "sirolimus"], None),
    ("CLASS biologic / JAK immunomodulator", ["tocilizumab", "anakinra", "baricitinib", "adalimumab",
                                              "infliximab", "etanercept"], None),
    ("CLASS antiretroviral (HIV)", ["emtricitabine", "tenofovir disoproxil", "tenofovir alafenamide", "ritonavir",
                                    "dolutegravir", "zidovudine", "cobicistat", "elvitegravir", "bictegravir",
                                    "darunavir", "lamivudine", "efavirenz", "raltegravir", "fosamprenavir",
                                    "didanosine", "indinavir", "zalcitabine", "lopinavir", "saquinavir",
                                    "stavudine"], None),
    ("CLASS bisphosphonate", ["alendronic acid", "zoledronic acid", "pamidronate", "risedronate"], None),
    ("CLASS erythropoiesis-stimulating agent", ["epoetin alfa", "darbepoetin"], None),
    ("CLASS benzodiazepine", ["diazepam", "clonazepam", "lorazepam", "midazolam", "alprazolam"], None),
    ("CLASS antidepressant (SSRI/SNRI)", ["sertraline", "fluoxetine", "duloxetine", "milnacipran", "citalopram",
                                          "escitalopram", "venlafaxine"], None),
    ("CLASS dementia drug", ["donepezil", "galantamine", "memantine", "rivastigmine", "tacrine"], None),
    ("CLASS antiepileptic", ["carbamazepine", "levetiracetam", "valproate", "lamotrigine", "phenytoin"], None),
    ("CLASS systemic antibiotic", ["amoxicillin", "clavulanate", "penicillin v", "penicillin g", "ciprofloxacin",
                                   "cefazolin", "nitrofurantoin", "cefuroxime", "cephalexin", "sulfamethoxazole",
                                   "trimethoprim", "piperacillin", "vancomycin", "doxycycline", "azithromycin",
                                   "clindamycin", "fosfomycin", "cefaclor", "cefpodoxime", "ceftriaxone",
                                   "ampicillin", "cefdinir", "aztreonam"], None),
    ("CLASS antihistamine", ["loratadine", "cetirizine", "fexofenadine", "diphenhydramine", "chlorpheniramine",
                             "astemizole", "terfenadine", "doxylamine"], None),
]


def _ingredients(s: str) -> list[str]:
    return [p.strip() for p in str(s).split(";") if p.strip() and p.strip() != "nan"]


def _match_ing(pattern: str, ing: str) -> bool:
    return ing.startswith(pattern[:-1]) if pattern.endswith("*") else ing == pattern


# ---------------------------------------------------------------------------
# Procedures
# ---------------------------------------------------------------------------

PROC_GROUPS: list[tuple[str, list[str], str | None]] = [
    ("Dialysis (renal dialysis or hemodialysis)", ["265764009", "302497006"], None),
    ("Kidney transplant", ["70536003", "711446003"], None),
    ("Coronary artery bypass graft (CABG, any)", ["232717009", "418824004", "414088005"], None),
    ("Coronary revascularization (PCI or CABG)", ["415070008", "232717009", "418824004", "414088005"], None),
    ("Aortic valve replacement (surgical or TAVI)", ["26212005", "773996000"], None),
    ("Chemotherapy (procedure records)", ["367336001", "703423002", "394894008"], "drug records are in MEDICATIONS"),
    ("Radiotherapy (any, incl. brachytherapy)", ["33195004", "1287742003", "703423002", "447759004", "113120007",
                                                 "384692006", "385798007"], None),
    ("Breast cancer surgery (lumpectomy / excision of breast lesion)", ["392021009", "392023007"], None),
    ("Hematopoietic stem cell / bone marrow transplant", ["58776007", "234336002", "58390007"], None),
    ("Mechanical ventilation / intubation", ["40617009", "243150007", "52765003", "112798008"], None),
    ("Organ transplant (any: kidney, lung, heart)", ["70536003", "711446003", "88039007", "232657004", "32413006"],
     None),
]

_PROC_DROP_RE = re.compile(
    r"referral|education|assessment|screening|discussion|scheduling|notification|certification|documentation"
    r"|anticipatory|care plan|coordination|information gathering|liaising|review|counsel|interview|evaluation"
    r"|history taking|history and physical|physical exam|examination|triage|discharge|admission|transfer"
    r"|postoperative care|intraoperative care|nursing care|professional|regime/therapy\)$|dental|tooth|teeth"
    r"|orthodontic|intraoral|mouth care|vital signs|face mask|observable entity|\(finding\)|\(situation\)"
    r"|preparation of patient|placing subject|kitchen|exercise class|posture|lab findings|psychosocial"
    r"|titer|antigen|antibody|culture|urinalysis|hemogram|smear|blood count|panel|specimen|laboratory test"
    r"|measurement|plain x-ray|anesthesia|fetal|fundal|labor|episiotomy|delivery|immunization|vaccine|antitoxin"
    r"|injection of epinephrine|intramuscular|intravenous injection|cannula|cannulation|cross clamp|cardioplegia"
    r"|sternotomy|opening of chest|incision|dressing|suture|immobilization|endotracheal|catheter into artery"
    r"|walk test|stair-climbing|range of motion|visual acuity|gonioscopy|intraocular|fundoscopy|telemedicine"
    r"|consultation|prescription|reexploration|multidisciplinary|response to treatment|pre-surgery|sputum"
    r"|tine test|blood group|glucose tolerance|sweat test|genetic mutations|susceptibility|resuscitation"
    r"|manipulation|reconciliation|plan of care|pregnancy test|sentinel|axillary|cd4|viral load|throat",
    re.I,
)
_PROC_KEEP_RE = re.compile(r"dialysis|transplant(?!.*referral)|rehabilitation|chemotherapy|radiation|hospice"
                           r"|transfusion", re.I)


# ---------------------------------------------------------------------------
# Encounters (catalogue v2)
# ---------------------------------------------------------------------------

_INPATIENT = ["32485007", "183452005", "305408004", "183460006", "183478001", "305342007", "305432006",
              "305411003", "183495009", "1505002", "76464004", "305351004", "397821002", "308251003",
              "711495003", "449214001"]
ENC_GROUPS: list[tuple[str, list[str], str | None]] = [
    ("Hospital admission, any inpatient stay (incl. emergency, surgical, ICU admissions)", _INPATIENT,
     "use for 'hospitalized' / 'hospitalization'"),
    ("Emergency visit or emergency admission (ER, emergency hospital admission)",
     ["50849002", "4525004", "183452005", "183460006", "183478001"], None),
    ("Emergency hospital admission (unplanned admission)", ["183452005", "183460006", "183478001"], None),
    ("ICU admission or transfer", ["305351004", "397821002", "711495003"], None),
    ("Outpatient / clinic visit (check-up, problem, symptom, follow-up, consultation)",
     ["185349003", "185345009", "185347001", "390906007", "698314001", "308335008", "185389009", "281036007",
      "162673000", "108219001", "86013001", "40274000", "371883000", "439740005"], None),
    ("Urgent care visit", ["702927004"], None),
    ("Telehealth / telephone encounter", ["185317003", "453131000124105", "448337001", "185316007"], None),
    ("Hospice admission", ["305336008"], None),
    ("Prenatal or postnatal visit", ["424619006", "424441002", "169762003"], None),
]
_ENC_DROP_RE = re.compile(r"death certification|\((disorder|finding|situation)\)|vaccine|prenatal detection", re.I)


# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------


def build_catalogue(vocab_dir: Path, lab_profile: dict[str, dict] | None = None,
                    min_patients: int = 3, encounters: bool = False) -> Catalogue:
    """``encounters=True`` (catalogue v2, rule format v1.1) adds the E section; ids of the
    other sections are the same as in v1."""
    vocab_dir = Path(vocab_dir)
    lab_profile = lab_profile or {}
    cat = Catalogue(version="cat-v2" if encounters else "cat-v1")
    counters = defaultdict(int)
    seen: set[tuple[str, tuple[str, ...]]] = set()

    def add(kind: str, name: str, codes, **kw) -> Entry | None:
        codes = tuple(sorted(set(codes)))
        if not codes or (kind, codes) in seen:
            return None
        seen.add((kind, codes))
        counters[kind] += 1
        e = Entry(id=f"{KIND_PREFIX[kind]}{counters[kind]}", kind=kind, name=name, codes=codes, **kw)
        cat.entries[e.id] = e
        return e

    # -- conditions --
    cond = pd.read_csv(vocab_dir / "vocab_cond.csv", dtype=str)
    cond["n"] = cond["n_patients"].astype(int)
    npat = {f"{r.system}:{r.code}": r.n for r in cond.itertuples()}
    for name, sel, note in COND_GROUPS:
        codes = _cond_group_codes(sel, cond)
        if codes:
            add("cond", name, codes, note=note, n_patients=max(npat.get(c, 0) for c in codes))
    sn = cond[cond.system == "SNOMED"].sort_values(["n", "code"], ascending=[False, True])
    for r in sn.itertuples():
        tag = r.semantic_tag if isinstance(r.semantic_tag, str) else None
        if tag is None and str(r.is_disorder) != "True":
            continue
        if tag is not None and tag not in _COND_KEEP_TAGS:
            continue
        if r.n < min_patients or _COND_DROP_RE.search(r.display):
            continue
        add("cond", _clean_display(r.display), [f"SNOMED:{r.code}"], n_patients=r.n)

    # -- labs --
    lab = pd.read_csv(vocab_dir / "vocab_lab.csv", dtype=str)
    lab["n"] = lab["n_patients"].astype(int)
    lab = lab.sort_values(["n", "code"], ascending=[False, True])
    vocab_unit = dict(zip(lab.code, lab.unit))
    by_code = {r.code: r for r in lab.itertuples()}
    grouped = {c: g for g, cs in LAB_GROUPS for c in cs}
    done_groups: set[str] = set()

    def lab_entry(name: str, codes: list[str]):
        rows = [by_code[c] for c in codes if c in by_code]
        if not rows:
            return
        sys_codes = [f"{r.system}:{r.code}" for r in rows]
        vt = "text" if all(r.value_type == "text" for r in rows) else "numeric"
        n = max(r.n for r in rows)
        if vt == "text":
            texts: dict[str, int] = defaultdict(int)
            for r in rows:
                for t, k in (lab_profile.get(r.code, {}).get("texts") or {}).items():
                    texts[t] += k
            vals = tuple(sorted(texts, key=lambda t: (-texts[t], t)))[:12]
            add("lab", name, sys_codes, n_patients=n, value_type="text", text_values=vals)
        else:
            main = rows[0]

            def f(x):
                try:
                    return float(x)
                except (TypeError, ValueError):
                    return None
            add("lab", name, sys_codes, n_patients=n, value_type="numeric",
                units=_lab_units([r.code for r in rows], lab_profile, vocab_unit),
                p1=f(main.p1), p50=f(main.p50), p99=f(main.p99))

    for r in lab.itertuples():
        if r.code in _LAB_DROP or r.code.startswith(_LAB_DROP_PREFIX) or _LAB_DROP_RE.search(r.display):
            continue
        if r.code in grouped:
            g = grouped[r.code]
            if g not in done_groups:
                done_groups.add(g)
                lab_entry(g, next(cs for gg, cs in LAB_GROUPS if gg == g))
            continue
        name = LAB_NAMES.get(r.code) or _short_lab(r.display)
        lab_entry(name, [r.code])

    # -- medications --
    med = pd.read_csv(vocab_dir / "vocab_med.csv", dtype=str)
    med["n"] = med["n_patients"].astype(int)
    prod_ings = {r.code: _ingredients(r.ingredients) for r in med.itertuples()}
    prod_disp = dict(zip(med.code, med.display))
    prod_n = dict(zip(med.code, med.n))
    ing_codes: dict[str, set[str]] = defaultdict(set)
    for code, ings in prod_ings.items():
        for i in ings:
            ing_codes[i].add(code)
    for name, pats, disp_re in MED_CLASSES:
        codes, members = set(), set()
        for code, ings in prod_ings.items():
            if disp_re and not re.search(disp_re, prod_disp[code], re.I):
                continue
            for i in ings:
                if any(_match_ing(p, i) for p in pats):
                    codes.add(code)
                    members.add(i)
        if codes:
            add("med", name, [f"RXNORM:{c}" for c in codes], members=tuple(sorted(members)),
                n_patients=max(prod_n[c] for c in codes))
    for ing in sorted(ing_codes, key=lambda i: (-sum(prod_n[c] for c in ing_codes[i]), i)):
        codes = ing_codes[ing]
        add("med", ing, [f"RXNORM:{c}" for c in codes], n_patients=max(prod_n[c] for c in codes))

    # -- procedures --
    proc = pd.read_csv(vocab_dir / "vocab_proc.csv", dtype=str)
    proc["n"] = proc["n_patients"].astype(int)
    psn = proc[proc.system == "SNOMED"]
    have = set(psn.code)
    pn = dict(zip(psn.code, psn.n))
    for name, codes, note in PROC_GROUPS:
        cs = [c for c in codes if c in have]
        if cs:
            add("proc", name, [f"SNOMED:{c}" for c in cs], note=note, n_patients=max(pn[c] for c in cs))
    for r in psn.sort_values(["n", "code"], ascending=[False, True]).itertuples():
        if r.n < min_patients:
            continue
        if _PROC_DROP_RE.search(r.display) and not _PROC_KEEP_RE.search(r.display):
            continue
        add("proc", re.sub(r" \((regime/therapy)\)$", "", _clean_display(r.display)), [f"SNOMED:{r.code}"],
            n_patients=r.n)

    # -- encounters (v2) --
    if encounters and (vocab_dir / "vocab_enc.csv").exists():
        enc = pd.read_csv(vocab_dir / "vocab_enc.csv", dtype=str)
        enc["n"] = enc["n_patients"].astype(int)
        esn = enc[enc.system == "SNOMED"]
        ehave = set(esn.code)
        en = dict(zip(esn.code, esn.n))
        for name, codes, note in ENC_GROUPS:
            cs = [c for c in codes if c in ehave]
            if cs:
                add("enc", name, [f"SNOMED:{c}" for c in cs], note=note, n_patients=max(en[c] for c in cs))
        for r in esn.sort_values(["n", "code"], ascending=[False, True]).itertuples():
            if r.n < min_patients or _ENC_DROP_RE.search(r.display):
                continue
            add("enc", re.sub(r" \((regime/therapy|environment|qualifier value)\)$", "", _clean_display(r.display)),
                [f"SNOMED:{r.code}"], n_patients=r.n)

    return cat


# What the vocabulary says exists, for the "never invent a code" check.
def vocabulary_keys(vocab_dir: Path) -> set[str]:
    out = set()
    for k in ("cond", "lab", "med", "proc", "enc"):
        f = Path(vocab_dir) / f"vocab_{k}.csv"
        if not f.exists():
            continue
        df = pd.read_csv(f, dtype=str)
        out |= {f"{k}:{s}:{c}" for s, c in zip(df.system, df.code)}
    return out
