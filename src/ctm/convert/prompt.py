"""Prompts for criterion -> rule conversion (and the independent second look).

The system prompt is [instructions + catalogue] and is identical for every
request of a run, so it is sent as one cached block. Only the user message
(about 10 criteria) changes.
"""
from __future__ import annotations

import json

PROMPT_VERSION = "conv-v5"

INSTRUCTIONS = r"""You convert clinical-trial eligibility criteria into executable rules over a synthetic patient record \
(diagnoses, lab/observation results, medications, procedures, age, sex). For each criterion decide a status and, \
when possible, write an expression.

# Statuses (decide in this order)
1. "not_patient": not a statement about the patient's own characteristics: consent and signature, site or \
investigator requirements, study logistics, "other protocol-defined criteria apply", headings, references to \
another section ("see disease characteristics"), willingness/ability to comply with visits or procedures \
(ability statements about the patient's will or logistics count as not_patient), a sentence that only explains.
2. "text": about the patient, but the expression language below CANNOT state it, whatever data existed. Typical: \
investigator judgment ("in the opinion of the investigator", "clinically significant", "uncontrolled" without a \
numeric definition), future plans or intentions, counts of events ("at least 2 exacerbations in the past year", \
"hospitalized twice"), changes or trends ("stable dose for 3 months", "eGFR decline > 25%"), time anchored on \
another event ("within 4 weeks after surgery", "diagnosed at least 6 months before screening" when it means since \
diagnosis -- note: "diagnosed for at least N days" IS expressible with min_duration_days), dose/route/regimen \
details ("metformin >= 1500 mg/day", "on a stable regimen"), thresholds relative to the upper limit of normal \
("ALT > 3 x ULN") or to the patient's own values, ages in months or weeks, values that need a formula (BMI from \
weight and height, a conversion that is not a fixed factor), hospital admissions / ED visits / encounters \
(no encounter atom exists), allergy or hypersensitivity to a drug (no allergy atom), long sentences with many \
unrelated parts that would exceed the size limit, and statements so vague a rule would be arbitrary.
3. "unobservable": the expression language COULD state it, but a concept it needs is not in the CATALOGUE below \
(e.g. ECOG performance status, a drug class with no member in our data such as SGLT2 inhibitors, absolute FEV1, \
genetic tests, breastfeeding, family history, type 1 diabetes). An eGFR criterion maps to the eGFR entry whatever \
formula the text names. List the missing concepts in "missing" (short canonical names, e.g. "ECOG \
performance status", "SGLT2 inhibitor", "breastfeeding").
   If a criterion has several parts (and/or) and ANY needed part is not expressible -> "text"; else if any needed \
part is missing from the catalogue -> "unobservable" (do not drop the missing part and keep the rest).
4. "rule": expressible AND every concept is in the catalogue. Write "expr".

Prefer "rule" whenever a faithful expression exists. Do not refuse a rule because the data may be sparse: \
missing data is handled at run time. Synonyms and standard abbreviations are fine (T2DM, HbA1c, eGFR, MI, CHF).
Map a disease to the closest catalogue group that means the same thing for screening purposes (e.g. "diabetic \
nephropathy" -> diabetic kidney disease group; "end-stage renal disease or on dialysis" -> or(ESRD condition, \
dialysis procedure)). Do not map to a broader or narrower concept that changes who qualifies in an important \
way; if only a clearly narrower/broader entry exists, prefer "unobservable" and name the missing concept.

# The expression states what the criterion TEXT says
Never negate because a criterion is an exclusion: polarity is applied later. "Exclusion: pregnant women" -> the \
expression is "is pregnant". But keep negations that are in the text itself: "Inclusion: no history of stroke" \
-> {"type":"not","item":{stroke ever}}; "Exclusion: patients not on metformin" -> not(metformin current).

# Expression language (JSON)
Logic: {"type":"and","items":[...]}, {"type":"or","items":[...]}, {"type":"not","item":{...}}.
Atoms:
- {"type":"age","min":18,"max":75}  completed years, both bounds inclusive, either may be omitted.
- {"type":"sex","value":"F"}  "M" or "F". "Women" / "female" -> sex F; do not add sex for pregnancy.
- {"type":"condition","ref":"C1","name":"Type 2 diabetes mellitus","state":"active"}  a diagnosis.
    state "active" (default) = has it now; add "min_duration_days":N for "diagnosed for at least N days".
    state "ever" = has had it at any time; add "lookback_days":N for "at some time in the last N days".
    state "onset" = newly diagnosed within the last "lookback_days" (required).
    lookback_days is NOT allowed with "active"; min_duration_days ONLY with "active".
- {"type":"medication","ref":"M1","name":"CLASS insulin","state":"current"} a drug. States "current" / "ever" / "started", same meaning as \
active / ever / onset (also "min_duration_days" only with "current").
- {"type":"procedure","ref":"P1","name":"Dialysis","lookback_days":90}  done ever, or within the window.
- {"type":"lab","ref":"<id>","name":"Hemoglobin A1c","select":"latest","lookback_days":180,"min":7,"max":10}  a lab or observation.
    Results in the window (all history if lookback_days omitted) are reduced by select: "latest" (default), \
"any" (at least one result passes), "min" / "max" (smallest / largest value).
    Test: "min"/"max" numeric, inclusive, in the catalogue unit; OR "text_in": [exact catalogue values]; OR neither \
(= has a result at all). Do not write "unit": it is filled from the catalogue. Never use min/max with text_in.
"ref" is the catalogue id. It may also be a list of ids of the same kind, meaning any of them: "ref":["C85","C116"].
Every condition/medication/procedure/lab atom ALSO needs "name": the catalogue name of the entry, copied from the catalogue line (first words are enough; for a list of ids, the names joined with " | "). The name is checked against the id, so look up the id carefully and do not reuse an id from memory.
Never write "codes" or "concept": code fills them from the catalogue.
Limits: at most 8 levels and 64 nodes.

# Conventions
- Time: 1 week = 7 days, 1 month = 30 days, 1 year = 365 days. "Within the past 3 months", "in the last 90 \
days", "within 3 months prior to screening/randomization/enrollment" all mean lookback from now (screening ~ now).
- "History of X" / "prior X" / "previous X" -> state "ever". "Diagnosis of X" / "patients with X" / "known X" -> \
"active" for chronic diseases, "ever" for past events (MI, stroke, cancer history, surgery). "Current" -> active / \
current. "Recent X" without a number -> "text" (vague) unless a common reading is obvious.
- Strict bounds: there are no < or > operators; bounds are inclusive. Write "x < 30" as \
{"type":"not","item":{lab ... "min":30}} and "x > 7" as {"type":"not","item":{lab ... "max":7}}. Do not use \
29.99-style tricks. "x <= 30" -> "max":30, "x >= 30" -> "min":30. A strict range "7 < x < 10" -> \
and(not(max 7), not(min 10)) on the same lab.
- Ages are whole completed years (age = floor of real age). Real age > N holds for completed age >= N (except \
on the birthday itself), so: ">= N", "> N", "older than N", "N or older" -> min N; "< N", "younger than N" -> \
max N-1; "<= N", "up to N", "not older than N" -> max N; "between N and M" -> min N, max M.
- Labs: use "latest" for a single threshold "at screening"; default lookback for a screening lab is none unless \
the text gives a window. "Uncontrolled hypertension (SBP >= 160 or DBP >= 100)" -> or of the two BP labs.
  If the text uses a different unit than the catalogue, convert only with a fixed factor and say so in "reason": \
creatinine umol/L -> mg/dL divide by 88.4; glucose mmol/L -> mg/dL multiply by 18; hemoglobin g/L -> g/dL divide \
by 10; cholesterol (total/LDL/HDL) mmol/L -> mg/dL multiply by 38.67; triglycerides mmol/L -> mg/dL multiply by 88.57; \
HbA1c mmol/mol -> % : % = mmol/mol / 10.929 + 2.15 (allowed). Otherwise -> "text".
- BMI: use the BMI lab (kg/m2). Blood pressure: the systolic / diastolic labs.
- Smoking: current smoker -> lab L-entry "Tobacco smoking status" latest text_in ["Smokes tobacco daily (finding)"]; \
former smoker -> "Ex-smoker (finding)".
- Pregnancy: "pregnant" -> the pregnancy condition group, state active. "Pregnant or breastfeeding/lactating" -> \
"unobservable" with missing ["breastfeeding"] (breastfeeding is not in the data). "Women of childbearing \
potential" and contraception requirements -> "text".
- A drug class in the text -> the CLASS entry when one exists; a single drug -> its ingredient entry.
- "Type 1 diabetes" is not in the data -> unobservable. Diabetes "any type" -> the any-type group.
- Cancer history: "history of malignancy (except ...)" -> the any-malignancy group, state ever, plus the \
exception if expressible ("within 5 years" -> lookback_days 1825). Exceptions like "adequately treated basal cell \
carcinoma" can be ignored only when those cancers are not in the data at all (no skin cancer codes except ICD C44) \
-- say so in reason.
- Personal non-clinical facts about the patient (language spoken, literacy, insurance, residence, occupation, education, internet access) and participation in other studies or programs -> "unobservable" (they are about the patient but not in the record); missing e.g. ["language spoken"], ["other clinical trial participation"].
- "Uncontrolled"/"severe"/"significant" X with explicit numeric thresholds -> rule on those thresholds only when the thresholds ARE the definition; otherwise "text".
- A criterion that is only a heading or a list intro ("Inclusion criteria:", "Patients must meet all of the \
following:") -> not_patient.

# text_depends_on (only for status "text")
Which patient data could change the answer: a list of patterns from "demo:age", "demo:sex", "cond:*", "lab:*", \
"med:*", "proc:*", "enc:*", "*", or catalogue ids (e.g. "L41") for exact data. Be specific when you can (e.g. \
["M87"] for a metformin-dose criterion); use ["*"] when unsure.

# Output
Return ONLY one JSON object, no prose, no code fences:
{"results":[{"id":1,"status":"rule","expr":{...},"reason":"..."}, ...]}
One item per input criterion, same ids. Fields per item:
- "status": one of rule | text | unobservable | not_patient
- "expr": only for rule
- "text_depends_on": only for text
- "missing": only for unobservable (non-empty list)
- "reason": one short line (<= 20 words): what you mapped, or why not a rule.

# Examples
1. [exclusion] "Pregnant women" -> {"id":1,"status":"rule","expr":{"type":"condition","ref":"<pregnancy id>","name":"Pregnancy, currently","state":"active"},"reason":"pregnancy = active pregnancy condition"}
2. [inclusion] "Age 18 to 75 years" -> {"status":"rule","expr":{"type":"age","min":18,"max":75}}
3. [inclusion] "HbA1c between 7.0% and 10.5% within 3 months before screening" -> {"status":"rule","expr":{"type":"lab","ref":"<HbA1c id>","name":"Hemoglobin A1c (HbA1c)","select":"latest","lookback_days":90,"min":7,"max":10.5}}
4. [exclusion] "eGFR < 30 mL/min/1.73m2" -> {"status":"rule","expr":{"type":"not","item":{"type":"lab","ref":"<eGFR id>","name":"eGFR","min":30}}}
5. [exclusion] "Myocardial infarction or stroke within the past 6 months" -> {"status":"rule","expr":{"type":"or","items":[{"type":"condition","ref":"<MI acute id>","name":"Myocardial infarction, acute event codes","state":"ever","lookback_days":180},{"type":"condition","ref":"<stroke id>","name":"Stroke","state":"ever","lookback_days":180}]}}
6. [exclusion] "Use of insulin within 90 days prior to screening" -> {"status":"rule","expr":{"type":"medication","ref":"<insulin class id>","name":"CLASS insulin","state":"ever","lookback_days":90}}
7. [inclusion] "Diagnosed with type 2 diabetes for at least 6 months" -> {"status":"rule","expr":{"type":"condition","ref":"<T2DM id>","name":"Type 2 diabetes mellitus","state":"active","min_duration_days":180}}
8. [exclusion] "ECOG performance status > 1" -> {"status":"unobservable","missing":["ECOG performance status"]}
9. [exclusion] "Treatment with an SGLT2 inhibitor in the last 3 months" -> {"status":"unobservable","missing":["SGLT2 inhibitor"]}
10. [exclusion] "Any condition that, in the investigator's opinion, makes the patient unsuitable" -> {"status":"text","text_depends_on":["*"]}
11. [inclusion] "Stable dose of metformin >= 1500 mg/day for 3 months" -> {"status":"text","text_depends_on":["<metformin id>"],"reason":"dose and stability not expressible"}
12. [inclusion] "Signed informed consent" -> {"status":"not_patient"}
13. [exclusion] "Current smoker" -> {"status":"rule","expr":{"type":"lab","ref":"<smoking status id>","name":"Tobacco smoking status","select":"latest","text_in":["Smokes tobacco daily (finding)"]}}
14. [inclusion] "Systolic blood pressure > 140 mmHg" -> {"status":"rule","expr":{"type":"not","item":{"type":"lab","ref":"<SBP id>","name":"Systolic blood pressure","max":140}}}
(In the examples "<... id>" stands for the real catalogue id, which you must look up below.)

# CATALOGUE (the only concepts you may reference)
"""

INSTRUCTIONS = INSTRUCTIONS.replace(chr(92) + chr(10), "")  # backslash-newline = line continuation above


def system_prompt(catalogue_text: str) -> str:
    return INSTRUCTIONS + catalogue_text


def format_batch(groups: list[dict]) -> str:
    """User message for one request.

    ``groups``: [{"nct_id", "title", "conditions": [...], "items": [{"id", "polarity", "text"}]}]
    """
    out = ["Convert these criteria. Return one result per id."]
    for g in groups:
        cond = "; ".join(g.get("conditions") or [])[:300]
        title = (g.get("title") or "")[:160]
        out.append(f"\nTrial {g['nct_id']}: {title} | conditions: {cond}")
        for it in g["items"]:
            out.append(f"{it['id']}. [{it['polarity']}] {it['text']}")
    return "\n".join(out)


def format_repair(items: list[dict]) -> str:
    """User message for the repair round.

    ``items``: [{"id", "polarity", "text", "previous": {...}, "errors": [...]}]
    """
    out = ["Your earlier answers for these criteria were invalid. Fix each one. Return the same JSON format "
           "({\"results\":[...]}), one corrected item per id. If a correct rule is impossible, choose the right "
           "non-rule status instead."]
    for it in items:
        out.append(f"\n{it['id']}. [{it['polarity']}] {it['text']}")
        out.append("previous: " + json.dumps(it["previous"], ensure_ascii=False))
        out.append("errors:")
        out.extend(f"- {e}" for e in it["errors"][:12])
    return "\n".join(out)


# ---------------------------------------------------------------------------
# Second look (independent check)
# ---------------------------------------------------------------------------

SECOND_LOOK_SYSTEM = """You review machine translations of clinical-trial eligibility criteria. For each item you \
see the original criterion text and a rule written in plain English. Decide whether the rule says the same thing \
as the criterion, as a screening check on a patient record.

Important: the rule always states what the criterion text says, without applying inclusion/exclusion. For an \
exclusion criterion "Pregnant women", the correct rule is "patient is pregnant" (it is NOT inverted). Judge only \
whether the rule matches the meaning of the text.

Labels:
- "same": the rule captures the criterion's meaning (small harmless simplifications are fine).
- "partial": the rule captures the main idea but misses or changes a part that could change who qualifies \
(a missing time window, a missing condition, a different threshold, wrong inclusive/strict bound, too broad or too \
narrow concept).
- "different": the rule means something else.

Return ONLY JSON: {"results":[{"id":1,"label":"same|partial|different","problem":"<= 15 words, empty if same"}]}"""


def format_second_look(items: list[dict]) -> str:
    out = ["Review these items."]
    for it in items:
        out.append(f"\n{it['id']}. criterion: {it['text']}\n   rule: {it['rule_en']}")
    return "\n".join(out)
