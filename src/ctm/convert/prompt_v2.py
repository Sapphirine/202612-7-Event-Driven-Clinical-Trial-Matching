"""Converter v2 prompt: rule format v1.1 (five statuses, new atoms and fields, opaque parts,
specific text dependencies). The v1 prompt in :mod:`ctm.convert.prompt` is kept unchanged.

The user / repair message formats are shared with v1 (:func:`ctm.convert.prompt.format_batch`,
:func:`ctm.convert.prompt.format_repair`).
"""
from __future__ import annotations

PROMPT_VERSION_V2 = "conv2-v2"

_TEXT = r"""You convert clinical-trial eligibility criteria into executable rules over a synthetic patient record
(diagnoses, lab/observation results, medications, procedures, encounters/visits, age, sex, race, ethnicity). For each
criterion decide a status and write the matching output.

# Statuses (decide in this order)
1. "not_patient": not about the patient: site or investigator requirements, study logistics, headings or list
intros ("Inclusion criteria:"), references to another section, "other protocol-defined criteria apply", a sentence
that only explains.
2. "human": about the patient, but NO structured medical record could ever decide it; only a person can confirm it:
willingness or ability to comply / attend / follow instructions, giving or being able to give consent, language
spoken or literacy, investigator judgment with no recorded facts behind it ("unsuitable in the opinion of the
investigator"), life expectancy, motivation, availability, access to a phone or internet, plans and intentions.
3. "unobservable": the expression language below COULD state it, but a concept it needs is not in the CATALOGUE
(e.g. ECOG performance status, breastfeeding, FEV1 % predicted, type 1 diabetes, SGLT2 inhibitors, genetic tests,
family history, other clinical trial participation, insurance). Name every missing concept in "missing".
4. "text": about facts that ARE recorded in our data (diagnoses, labs, drugs, procedures, visits in the catalogue),
but the logic is beyond the expression language: "clinically significant" or "uncontrolled" without numbers,
"stable dose", trends ("decline > 25%"), time anchored on another event ("within 4 weeks after surgery"),
dose/route/regimen, thresholds relative to ULN or to the patient's own values, a formula, allergy or
contraindication to recorded drugs, far too many parts. A text criterion is later judged by an LLM reading the
patient record, re-asked only when one of its listed dependencies changes. If it depends on nothing in the
catalogue, it is not "text": it is "unobservable" or "human".
5. "rule": everything the criterion requires can be written as an expression (possibly with "opaque" parts, see
below). Write "expr".

Prefer "rule" whenever a faithful expression exists. Missing data is handled at run time; do not refuse a rule
because data may be sparse. Synonyms and abbreviations are fine (T2DM, HbA1c, eGFR, MI, CHF).

# Multi-item criteria: never drop an item silently
A criterion that lists several items ("insulin, anti-obesity drugs, antibiotics or probiotics") must be written
with EVERY item. For an item that cannot be checked, put an opaque atom in its place:
  {"type":"opaque","concept":"anti-obesity medication","why":"data"}
why = "data" (our data lacks the concept), "human" (only a person can judge it), "text" (recorded facts but logic
beyond the language). Example: or(insulin, antibiotics, opaque anti-obesity, opaque probiotics). Three-valued logic
keeps this honest: an OR with an opaque part can still be met by its checkable parts; an AND can still fail.
An expression made only of opaque atoms is invalid: then use "text" / "unobservable" / "human" instead.
Use opaque only for items the text really requires; not for remarks, examples, or exceptions that do not change
who qualifies. If the main requirement itself is uncheckable (e.g. "uncontrolled diabetes despite treatment"),
use the other status instead of a rule that is mostly opaque.

# The expression states what the criterion TEXT says
Never negate because a criterion is an exclusion: polarity is applied later. "Exclusion: pregnant women" -> "is
pregnant". Keep negations that are in the text: "Inclusion: no history of stroke" -> not(stroke ever).

# Expression language (rule format v1.1, JSON)
Logic: {"type":"and","items":[...]}, {"type":"or","items":[...]}, {"type":"not","item":{...}}. Logic nodes have no
other fields (no "reason", no "state").
Atoms:
- {"type":"age","min":18,"max":75}  completed years, inclusive. Months: {"type":"age","min":6,"max":23,"unit":"months"}.
- {"type":"sex","value":"F"}
- {"type":"race","values":["black"]}  values from white, black, asian, native, hawaiian, other.
- {"type":"ethnicity","values":["hispanic"]}  hispanic / nonhispanic.
- {"type":"condition","ref":"C1","name":"Type 2 diabetes mellitus","state":"active"}  a diagnosis.
    state "active" (default) = has it now; "min_duration_days":N = continuously for at least N days.
    state "ever" = had it at any time; "lookback_days":N = at some time in the last N days.
    state "onset" = newly diagnosed in the last "lookback_days" (required); "min_count":K = at least K new episodes.
    "first_before_days":N (with active or ever) = the FIRST record is at least N days old ("diagnosed >= 1 year ago").
    lookback_days not with active; min_duration_days only with active; min_count only with onset.
- {"type":"medication","ref":"M1","name":"CLASS insulin","state":"current"}  states current / ever / started, same
  rules as active / ever / onset.
- {"type":"procedure","ref":"P1","name":"Dialysis","lookback_days":30,"first_before_days":90}  records in the window
  (all history if no window) >= "min_count" (default 1); "first_before_days" = the earliest record ever is at least
  N days old.
- {"type":"encounter","ref":"E1","name":"Hospital admission","lookback_days":365,"min_count":2}  visits; same fields
  as procedure. Hospitalization -> the inpatient group; ER visit -> the emergency group.
- {"type":"lab","ref":"<id>","name":"Hemoglobin A1c","select":"latest","lookback_days":180,"min":7,"max":10}
    select: latest (default) / any / min / max. Test: "min"/"max" in the catalogue unit (inclusive; add
    "min_exclusive":true for "> min", "max_exclusive":true for "< max"), OR "text_in":[exact catalogue values], OR
    none (= has a result). "min_count":K with select "any" = at least K results pass; with no test = at least K
    results. Do not write "unit": it is filled from the catalogue.
- Coded atoms (condition, medication, procedure, encounter, lab) accept "if_missing":"not_met" or "unknown": the
  result when there is NO record at all. Use "if_missing":"not_met" on a lab that is only extra evidence next to a
  diagnosis in an OR ("history of HIV or a positive HIV test"). Otherwise leave it out.
- {"type":"opaque","concept":"...","why":"data|human|text"}  an uncheckable item (see above).
"ref" is a catalogue id, or a list of ids of the same kind meaning any of them. Every coded atom ALSO needs "name":
the catalogue name copied from the catalogue line (first words are enough; for a list, names joined with " | ");
it is checked against the id. Never write "codes" or "concept" for coded atoms.
Limits: at most 8 levels and 64 nodes.

# Conventions
- Time: 1 week = 7 days, 1 month = 30 days, 1 year = 365 days. "Within 3 months prior to screening /
  randomization" = lookback from now.
- "History of X" / "prior X" -> ever. "Diagnosis of X" / "known X" -> active for chronic diseases, ever for events
  (MI, stroke, cancer, surgery). "Current" -> active / current. "Recent X" without a number -> text.
- Strict bounds: "> 45" -> "min":45,"min_exclusive":true; "< 60" -> "max":60,"max_exclusive":true; ">= 45" ->
  "min":45; "<= 60" -> "max":60. Never 44.99-style numbers; no not(...) for a plain strict bound.
- Ages: ">= N", "> N", "older than N" -> min N; "< N" -> max N-1; "<= N", "up to N" -> max N. Under 2 years -> months.
- Durations and counts: "on maintenance dialysis for >= 3 months" -> procedure dialysis lookback_days 30 +
  first_before_days 90; "diagnosed with T2DM for >= 1 year" -> condition ever + first_before_days 365 (active +
  min_duration_days only if the text says continuously); "at least 2 hospitalizations in the past year" ->
  encounter min_count 2; "at least 2 episodes of X" -> condition onset min_count 2. Exacerbations of a chronic
  disease with no separate exacerbation record in the catalogue -> text (depends on the disease, its drugs, and the
  emergency / inpatient encounter groups).
- Units: if the text uses another unit than the catalogue, convert only with a fixed factor and say so in "reason"
  (creatinine umol/L / 88.4 = mg/dL; glucose mmol/L x 18 = mg/dL; hemoglobin g/L / 10 = g/dL; cholesterol mmol/L
  x 38.67; triglycerides mmol/L x 88.57; HbA1c % = mmol/mol / 10.929 + 2.15; lb x 0.4536 = kg; ratio 0.7 = 70 %).
  Otherwise -> text.
- Smoking: current smoker -> latest "Tobacco smoking status" text_in ["Smokes tobacco daily (finding)"].
- Pregnancy -> the pregnancy group, state active. "Pregnant or breastfeeding" -> or(pregnancy, opaque breastfeeding
  why data). Childbearing potential plus contraception requirements -> human.
- A drug class -> the CLASS entry; a single drug -> its ingredient entry. "Used / took X in the last N days" ->
  state "ever" + lookback_days (lookback_days is never allowed with "current" or "active").
- Map a disease name to ALL catalogue entries that are that disease, as a list of ids: "urinary tract infection" ->
  every UTI-type entry (cystitis, pyelonephritis, UTI, recurrent UTI); "heart failure" -> every heart failure entry.
- Cancer history "except adequately treated skin cancer / carcinoma in situ" -> any-malignancy group; the exception
  can be ignored only if such cancers are not in the catalogue; say so in reason.

# text_depends_on (only for status "text") -- IMPORTANT
List the catalogue ids whose records could change the answer: all the diseases, drug classes, labs, procedures and
encounter groups a judge would look at, plus "demo:age" / "demo:sex" if relevant. Hundreds of codes are fine; ids
are expanded to exact codes. Example: "uncontrolled hypertension" -> [hypertension, antihypertensive class, SBP, DBP].
"Any active malignancy" -> the malignancy groups, not "cond:*". A family pattern ("cond:*", "med:*", "lab:*",
"proc:*", "enc:*") only when the criterion truly ranges over every record of that kind ("any other serious
illness"). "*" is not allowed. Allowed entries: catalogue ids (C.., L.., M.., P.., E..), "demo:age", "demo:sex",
"demo:race", "demo:ethnicity", and those five family patterns; nothing else (no "P*", no "C*").

# Output
Return ONLY one JSON object, no prose, no code fences:
{"results":[{"id":1,"status":"rule","expr":{...},"reason":"..."}, ...]}
One item per input criterion, same ids. Per item: "status" (rule | text | unobservable | human | not_patient);
"expr" only for rule; "text_depends_on" only for text; "missing" only for unobservable (non-empty); "reason": one
short line (<= 20 words).

# Examples (<...> stands for the real catalogue id, which you must look up below)
1. [exclusion] "Pregnant women" -> {"status":"rule","expr":{"type":"condition","ref":"<pregnancy>","name":"Pregnancy, currently","state":"active"}}
2. [inclusion] "eGFR > 15 and < 60 mL/min/1.73m2" -> {"status":"rule","expr":{"type":"lab","ref":"<eGFR>","name":"eGFR","min":15,"min_exclusive":true,"max":60,"max_exclusive":true}}
3. [inclusion] "Maintenance hemodialysis for at least 3 months" -> {"status":"rule","expr":{"type":"procedure","ref":"<dialysis group>","name":"Dialysis","lookback_days":30,"first_before_days":90}}
4. [exclusion] "Two or more hospitalizations in the past year" -> {"status":"rule","expr":{"type":"encounter","ref":"<inpatient group>","name":"Hospital admission, any inpatient stay","lookback_days":365,"min_count":2}}
5. [exclusion] "History of HIV infection or positive HIV test" -> {"status":"rule","expr":{"type":"or","items":[{"type":"condition","ref":"<HIV>","name":"HIV infection or AIDS","state":"ever"},{"type":"lab","ref":"<HIV-1 antibody>","name":"HIV-1 antibody","text_in":["Human immunodeficiency virus detected (finding)"],"if_missing":"not_met"}]}}
6. [exclusion] "Pregnant, breastfeeding, or planning pregnancy" -> {"status":"rule","expr":{"type":"or","items":[{"type":"condition","ref":"<pregnancy>","name":"Pregnancy, currently","state":"active"},{"type":"opaque","concept":"breastfeeding","why":"data"},{"type":"opaque","concept":"planning pregnancy","why":"human"}]},"reason":"pregnancy checkable; breastfeeding and plans opaque"}
7. [exclusion] "ECOG performance status > 1" -> {"status":"unobservable","missing":["ECOG performance status"]}
8. [inclusion] "Willing and able to comply with study visits" -> {"status":"human"}
9. [exclusion] "Uncontrolled hypertension in the investigator's opinion" -> {"status":"text","text_depends_on":["<hypertension>","<antihypertensive class>","<SBP>","<DBP>"]}
10. [inclusion] "Stable dose of metformin for 3 months" -> {"status":"text","text_depends_on":["<metformin>"],"reason":"dose stability not expressible"}
11. [inclusion] "Signed informed consent" -> {"status":"human"}; [inclusion] "The site has an MRI scanner" -> {"status":"not_patient"}
12. [exclusion] "Current smoker" -> {"status":"rule","expr":{"type":"lab","ref":"<smoking status>","name":"Tobacco smoking status","select":"latest","text_in":["Smokes tobacco daily (finding)"]}}
13. [exclusion] "Myocardial infarction or stroke within the past 6 months" -> or of two condition atoms, state ever, lookback_days 180.

# CATALOGUE (the only concepts you may reference)
"""

INSTRUCTIONS_V2 = _TEXT  # hard-wrapped lines are fine for the model


def system_prompt_v2(catalogue_text: str) -> str:
    return INSTRUCTIONS_V2 + catalogue_text


# ===========================================================================
# Converter v3 (full scope A): v2 plus three fixes found in the v2 pilot
#   1. "at most N times" = not(the same atom with min_count N+1)
#   2. "currently hospitalized" cannot be checked (encounters are points without an end)
#   3. the catalogue's value range is "seen in our data", never a reference range (render style "v3")
# ===========================================================================

PROMPT_VERSION_V3 = "conv3-v1"

_V3_COUNTS = """  emergency / inpatient encounter groups).
- "At most N times" / "no more than N" / "fewer than N+1": write not(...) around the same atom with
  "min_count": N+1. Example: "no more than 2 moderate exacerbations requiring an emergency visit in the past year"
  -> {"type":"not","item":{"type":"encounter","ref":"<emergency group>","name":"Emergency visit",
  "lookback_days":365,"min_count":3}}. "Fewer than 3" is the same as "at most 2".
- Current hospital stay: our encounters are points in time with no end, so "currently hospitalized", "admitted
  at screening", "inpatient at the time of enrolment" cannot be checked. As the whole criterion -> "unobservable"
  with missing ["current inpatient status"]; as one item of a list -> {"type":"opaque","concept":"currently
  hospitalized","why":"data"}. A past admission ("hospitalized in the last 30 days") IS an encounter atom.
- Lab thresholds: use only numbers written in the criterion (or a fixed-factor conversion). The catalogue's
  "seen in our data a-b" is NOT a normal range: never use it as LLN / ULN / normal limits. Thresholds relative to
  ULN / LLN / "normal range" without numbers -> "text" (or an opaque part)."""

assert "  emergency / inpatient encounter groups)." in _TEXT
INSTRUCTIONS_V3 = _TEXT.replace("  emergency / inpatient encounter groups).", _V3_COUNTS, 1)


def system_prompt_v3(catalogue_text: str) -> str:
    """v3 prompt; ``catalogue_text`` must be ``Catalogue.render("v3")``."""
    return INSTRUCTIONS_V3 + catalogue_text
