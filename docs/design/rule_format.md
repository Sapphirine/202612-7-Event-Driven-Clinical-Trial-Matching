# Rule format v1.1 and the matching core

Written 2026-11-24, changed to v1.1 the same day. Code is in `src/ctm/rules/`, `src/ctm/state/`, `src/ctm/match/`; tests are in `tests/rules/`, `tests/state/`, `tests/match/`.
The JSON Schema is in `src/ctm/rules/rule_schema.json` and can be put directly into the LLM prompt. In code the version number is `ctm.rules.FORMAT_VERSION = "1.1"`.

**Everything new in v1.1 is marked "v1.1".** v1.1 only adds and does not change: every valid v1 rule is still valid in v1.1 and gives the same results.
This was measured: for the 1,445 pilot rules, the canonical JSON written by the two versions is identical character by character; for 305 rules on 150 patients at 3 time points, all 137,250 evaluations give the same result and the same "next change time".

What v1.1 adds, in one line each:

| New item | What it solves |
|---|---|
| Lab `min_exclusive` / `max_exclusive` | Strict inequalities ("> 45", "< 60"), no more need to write `not` or 69.99 |
| `min_count` (procedure, encounter, lab, new diagnosis, new prescription) | "At least 2 times within a year" |
| `first_before_days` (procedure, encounter, diagnosis, medication) | "On dialysis for at least 3 months": the earliest occurrence is at least N days ago |
| `encounter` atom | Inpatient, emergency, outpatient |
| `if_missing` (every atom with codes) | For "diagnosis or lab", a missing lab counts as "not met" instead of "unknown" |
| Age `unit: "months"` | "6 months to 2 years" |
| `race` / `ethnicity` atoms | The patient table has race and ethnicity |
| `opaque` atom | When one sentence lists several things and only some can be checked, write the whole sentence and use it as a placeholder for the parts that cannot be checked |
| Status `human` | Criteria only a human can judge (willingness, investigator judgment, life expectancy, language, informed consent) |
| Validation "warnings" | Count how many text criteria still use `*` |
| The engine's `lazy_text` (Section 10) | For "patient-trial" pairs already ruled out by rules, stop asking the LLM |

## 1. Overall approach

1. Each eligibility criterion is translated only once, into a small JSON rule.
2. The medical record is a sequence of events. Each event affects only one kind of data, for example "lab LOINC 4548-4".
3. The dependency index records "which kind of data → which criteria use it". When an event arrives, only those criteria are re-evaluated.
4. Some criteria change even without events (a birthday, a record leaving the "past 6 months"). Each evaluation also gives "the earliest moment it can change", and a timer re-evaluates at that moment.

The core code uses only the Python standard library, with no Spark, Kafka, database or LLM calls, so it can be put as is into Spark jobs and the web backend.

## 2. The record for one criterion

| Field | Required | Description |
|---|---|---|
| `criterion_id` | Yes | `NCT01234567:inc:3`. The middle part is `inc` (inclusion), `exc` (exclusion) or `unk` (cannot tell) |
| `nct_id` | No | If omitted, taken from `criterion_id`; if given, must match |
| `polarity` | No | `inclusion` / `exclusion` / `unknown`; if omitted, taken from `criterion_id`; if given, must match |
| `text` | Yes | Original text |
| `status` | Yes | `rule` / `text` / `unobservable` / `human` (v1.1) / `not_patient` |
| `expr` | Required for `rule` | The expression, see below |
| `text_depends_on` | Only for `text` | Which data, when changed, require asking the LLM again; see Section 8 |
| `meta` | No | Source info (model, prompt version); not interpreted by the system |
| `format_version` | No (v1.1) | `"1"` or `"1.1"`, recorded only |

How the five statuses are assigned:

| Status | When to use | At runtime |
|---|---|---|
| `rule` | Can be written as an expression | Evaluated directly |
| `text` | About something in the medical record, but cannot be written as an expression | Handed to the LLM |
| `unobservable` | Could be written as an expression, but this data has no such concept (lactation, ECOG, FEV1 % predicted) | Always "unknown" |
| `human` (v1.1) | No medical record can decide it; only a human can confirm: willingness, investigator judgment, life expectancy, language ability, informed consent | Always "unknown", **never asks the LLM** |
| `not_patient` | Not about the patient (study site, investigator, procedures) | Skipped |

`depends_on` and `time_sensitive` are computed by the code from `expr`. If they are present in the input they are ignored.

**The most important convention: the expression states only what the original text says, whether inclusion or exclusion.**
The expression for "Exclusion: currently using insulin" is just "currently using insulin". Negation is done uniformly at the trial level.

## 3. Expressions

Logic nodes:

| type | Fields | Meaning |
|---|---|---|
| `and` | `items` (list) | All hold |
| `or` | `items` (list) | At least one holds |
| `not` | `item` (one) | Does not hold |

Ten atoms (v1.1 adds `encounter`, `race`, `ethnicity`, `opaque`):

| type | Fields | Meaning |
|---|---|---|
| `age` | `min`, `max` (inclusive), `unit` (v1.1: `years` default / `months`) | Counted in completed years (completed months). "18 to 65 years" = min 18, max 65, which holds until the day before the 66th birthday |
| `sex` | `value`: `M` / `F` | |
| `race` (v1.1) | `values`: some of `white` `black` `asian` `native` `hawaiian` `other` | The race in the patient table is one of them |
| `ethnicity` (v1.1) | `values`: `hispanic` / `nonhispanic` | The ethnicity in the patient table is one of them |
| `condition` | `concept`, `codes`, `state`, `lookback_days`, `min_duration_days`, `min_count` (v1.1), `first_before_days` (v1.1), `if_missing` (v1.1) | Diagnosis, see below |
| `medication` | Same as above; `state` uses `current` / `ever` / `started` | Medication; meanings correspond one to one with condition |
| `procedure` | `concept`, `codes`, `lookback_days`, `min_count` (v1.1), `first_before_days` (v1.1), `if_missing` (v1.1) | Has had some procedure |
| `encounter` (v1.1) | Same as procedure | A kind of encounter: inpatient, emergency, outpatient |
| `lab` | `concept`, `codes`, `select`, `lookback_days`, `min`, `max`, `min_exclusive` (v1.1), `max_exclusive` (v1.1), `unit`, `text_in`, `min_count` (v1.1), `if_missing` (v1.1) | Labs and other observations, see below |
| `opaque` (v1.1) | `concept` (the name of the part that cannot be checked), `why`: `data` / `human` / `text` | Always "unknown"; has no dependency keys and does not change over time. See below |

What `opaque` is for: the original text lists several things, some checkable and some not (not in the data, only a human can judge, need to read the record's original text).
**Do not silently drop the parts that cannot be checked** (the most common real error in the pilot); instead write the whole sentence, with the uncheckable parts as `opaque`. Three-valued logic then does the right thing automatically:

| Form | Result |
|---|---|
| `or(A, B, opaque)` | A or B met → met; otherwise → unknown (never wrongly "not met") |
| `and(A, opaque)` | A not met → not met; otherwise → unknown (never wrongly "met") |

So in "Exclusion: any of the following" the checkable items can still rule a patient out; in "Inclusion: A and the investigator agrees", A not met can still make the patient ineligible; but neither will ever be wrongly confirmed.
`why` corresponds to the status of a whole criterion: `data` ≈ `unobservable`, `human` ≈ `human`, `text` ≈ `text`.
`opaque` can only be placed inside `and` / `or` / `not`, and the whole expression must have at least one checkable atom; if everything is `opaque`, the whole criterion uses `text`, `unobservable` or `human` instead.
Counting "partial rules": `opaque_parts(criterion)` gives the `(concept, why)` of each `opaque`, and `has_opaque(criterion)` tells whether there is any.

`state` for `condition` / `medication`:

| state | Meaning | Fields that can go with it |
|---|---|---|
| `active` / `current` (default) | Has it now / is using it now | `min_duration_days`: continuously for at least this many days; `first_before_days` (v1.1) |
| `ever` | Has had it; with `lookback_days` it means "had it at some point within the window" | `lookback_days`, `first_before_days` (v1.1) |
| `onset` / `started` | Newly occurred / newly started within the window (`lookback_days` required) | `min_count` (v1.1): occurred at least this many times within the window |

`procedure` / `encounter`: the number of records within the window (no window means the whole history) ≥ `min_count` (default 1);
with `first_before_days` added, it also requires that **the earliest record** (not limited to the window) is at least N days ago.

The difference between `first_before_days` and `min_duration_days`: the former only looks at "how long ago the first time was", and gaps in between still count; the latter requires "continuously present over this period".

How `lab` is evaluated:

1. Take all results within the window (no `lookback_days` means the whole history).
2. Choose with `select`: `latest` the most recent one (default); `any` any one that matches is enough; `min` / `max` use the minimum / maximum value.
3. One of three checks: a numeric range `min` / `max` (inclusive, `unit` required; v1.1: `min_exclusive: true` means "strictly greater than min", `max_exclusive: true` means "strictly less than max"); text `text_in` (case-insensitive, whole string equal); with neither, it means "has a result".
4. v1.1 `min_count`: with `select: "any"` it means "at least N results match"; with no check it means "at least N results within the window".

Other rules:

- `codes` are always written as `system:code`, for example `SNOMED:44054006`, `LOINC:4548-4`, `RXNORM:106892`. Forms such as `SNOMED-CT` and `snomed` are automatically changed to `SNOMED`.
- A concept must list a full set of codes. For type 2 diabetes, also list complication codes such as "diabetic nephropathy"; medication codes are specific dose forms, so list all codes that contain the ingredient.
- `concept` is a human-readable name and is required.
- `unit` can be a single string or a set of synonymous spellings; for example eGFR has both `mL/min/{1.73_m2}` and `mL/min` in the synthetic data.
- `min_count: 1` and `min_exclusive: false` are defaults and are omitted in the canonical form.
- At most 8 levels and 64 nodes. Anything more complex should be classified as `text`.

## 4. Examples

### Already in v1

**Example 1 Age 18 to 75 years (inclusion)**

```json
{"criterion_id": "NCT00000001:inc:1", "text": "Age 18 to 75 years", "status": "rule",
 "expr": {"type": "age", "min": 18, "max": 75}}
```

**Example 2 Diagnosed with type 2 diabetes for at least 6 months, and continuously present (inclusion)**

```json
{"type": "condition", "concept": "Type 2 diabetes",
 "codes": ["SNOMED:44054006", "SNOMED:90781000119102", "SNOMED:157141000119108", "SNOMED:368581000119106"],
 "state": "active", "min_duration_days": 180}
```

When several codes in one set appear one after another, their time periods are joined, so "first 44054006, later replaced by a complication code" still counts as a full 6 months.

**Example 3 HbA1c 7% to 10% within the past 6 months (inclusion)**

```json
{"type": "lab", "concept": "Hemoglobin A1c", "codes": ["LOINC:4548-4"],
 "select": "latest", "lookback_days": 180, "min": 7, "max": 10, "unit": "%"}
```

**Example 4 Currently using insulin (exclusion)**

```json
{"criterion_id": "NCT00000001:exc:1", "text": "Current insulin therapy", "status": "rule",
 "expr": {"type": "medication", "concept": "Insulin", "codes": ["RXNORM:106892", "RXNORM:311034"]}}
```

The expression says "currently using", not "not using". `exc` is handled at the trial level.

**Example 5 Used insulin within 3 months before screening (exclusion)**

```json
{"type": "medication", "concept": "Insulin", "codes": ["RXNORM:106892", "RXNORM:311034"],
 "state": "ever", "lookback_days": 90}
```

90 days after stopping the drug, this criterion changes on its own from "met" to "not met", driven by a timer.

**Example 6 Myocardial infarction or stroke within the past 6 months (exclusion)**

```json
{"type": "or", "items": [
  {"type": "condition", "concept": "Myocardial infarction", "codes": ["SNOMED:22298006"],
   "state": "ever", "lookback_days": 180},
  {"type": "condition", "concept": "Stroke", "codes": ["SNOMED:230690007"],
   "state": "ever", "lookback_days": 180}]}
```

**Example 7 Currently smokes every day (exclusion)**

```json
{"type": "lab", "concept": "Tobacco smoking status", "codes": ["LOINC:72166-2"],
 "text_in": ["Smokes tobacco daily (finding)"]}
```

### New in v1.1

**Example 8 eGFR > 15 and < 60 (inclusion): strict inequalities**

```json
{"type": "lab", "concept": "eGFR", "codes": ["LOINC:33914-3"], "lookback_days": 365,
 "min": 15, "min_exclusive": true, "max": 60, "max_exclusive": true,
 "unit": ["mL/min/{1.73_m2}", "mL/min"]}
```

v1 could only write this as two `not`s: `not(≤ 15)` and `not(≥ 60)`. The v1 form is still valid and means the same.
"< 30" is `"max": 30, "max_exclusive": true`.

**Example 9 Maintenance hemodialysis for at least 3 months (inclusion)**

```json
{"type": "procedure", "concept": "Dialysis", "codes": ["SNOMED:265764009"],
 "lookback_days": 30, "first_before_days": 90}
```

Meaning: dialysis within the last 30 days (still on dialysis), and the first dialysis was at least 90 days ago.
v1 could only write "dialysis within 3 months", which means something else.

**Example 10 Hospitalized at least 2 times in the past year (exclusion): the new `encounter` atom**

```json
{"type": "encounter", "concept": "Hospital admission",
 "codes": ["SNOMED:32485007", "SNOMED:183452005", "SNOMED:305408004"],
 "lookback_days": 365, "min_count": 2}
```

For emergency use `SNOMED:50849002` (Emergency room admission). Encounter-type codes must be chosen from the encounter vocabulary.

**Example 11 At least 2 episodes of acute bronchitis in the past year (exclusion): count of new onsets**

```json
{"type": "condition", "concept": "Acute bronchitis", "codes": ["SNOMED:10509002"],
 "state": "onset", "lookback_days": 365, "min_count": 2}
```

It counts the number of "starts" within the window; several codes overlapping in the same period count only once. Medications work the same way: `"state": "started"` with `min_count` means "prescribed at least this many times".

**Example 12 At least 2 HbA1c results ≥ 7% in the past year (inclusion): lab counts**

```json
{"type": "lab", "concept": "Hemoglobin A1c", "codes": ["LOINC:4548-4"], "select": "any",
 "min": 7, "unit": "%", "lookback_days": 365, "min_count": 2}
```

**Example 12b At most 2 emergency visits in the past year (inclusion): "at most N times" = not "at least N+1 times"**

```json
{"type": "not", "item": {"type": "encounter", "concept": "Emergency visit",
  "codes": ["SNOMED:50849002", "SNOMED:183452005"], "lookback_days": 365, "min_count": 3}}
```

No new field: wrap the same atom in `not`, with the count written as N+1. Three-valued logic works as usual: when there is no record of a diagnosis, medication, procedure or encounter, it is "not met",
so "at most 2 times" holds; for lab counts, if one result's unit does not match (the count is uncertain), the inside is "unknown" and so is the outside.
Tests: `tests/convert/test_at_most.py`.

**Example 13 History of HIV infection, or a positive HIV test (exclusion): `if_missing`**

```json
{"type": "or", "items": [
  {"type": "condition", "concept": "HIV infection", "codes": ["SNOMED:86406008"], "state": "ever"},
  {"type": "lab", "concept": "HIV status", "codes": ["LOINC:55277-8", "LOINC:7917-8"],
   "text_in": ["Positive", "HIV positive"], "if_missing": "not_met"}]}
```

In v1 a missing diagnosis counted as "not met" and a missing lab as "unknown", so with "or" almost everyone was "unknown" (99.8% in the pilot).
When the lab is only another piece of evidence besides the diagnosis, write `"if_missing": "not_met"`: no test result is treated as no positive result.
`if_missing` only covers "no record at all"; a record that exists but does not match is always "not met".

**Example 14 6 months to 2 years (inclusion): age in months**

```json
{"type": "age", "min": 6, "max": 23, "unit": "months"}
```

"Under 2 years" = before 24 completed months, so max is 23.

**Example 15 Black or African American (inclusion): race**

```json
{"type": "race", "values": ["black"]}
```

Common wordings are automatically changed to standard values: "Black or African American" → `black`, "Hispanic or Latino" → `hispanic`.

**Example 16 Diagnosed with type 2 diabetes for at least 1 year (not required to be continuous)**

```json
{"type": "condition", "concept": "Type 2 diabetes", "codes": ["SNOMED:44054006", "SNOMED:90781000119102"],
 "state": "ever", "first_before_days": 365}
```

**Example 17 Exclusion: any of the following (one item is not in the data)**

Original text: "Any of the following: eGFR < 30 mL/min/1.73m2; myocardial infarction within 6 months; Child-Pugh class C hepatic impairment"

```json
{"criterion_id": "NCT00000001:exc:7", "text": "Any of the following: eGFR < 30; MI within 6 months; Child-Pugh C hepatic impairment",
 "status": "rule",
 "expr": {"type": "or", "items": [
   {"type": "lab", "concept": "eGFR", "codes": ["LOINC:33914-3"], "lookback_days": 365,
    "max": 30, "max_exclusive": true, "unit": ["mL/min/{1.73_m2}", "mL/min"]},
   {"type": "condition", "concept": "Myocardial infarction", "codes": ["SNOMED:22298006"],
    "state": "ever", "lookback_days": 180},
   {"type": "opaque", "concept": "Child-Pugh C hepatic impairment", "why": "data"}]}}
```

eGFR < 30 or myocardial infarction within 6 months → met, and the patient is ruled out. Neither → "unknown" (the liver function class cannot be checked), and the patient is "possibly eligible", never mistaken for "eligible".

**Example 18 Inclusion: type 2 diabetes, and the investigator considers the patient suitable for intensified insulin therapy**

```json
{"criterion_id": "NCT00000001:inc:9", "text": "Type 2 diabetes, considered suitable for intensified insulin therapy by the investigator",
 "status": "rule",
 "expr": {"type": "and", "items": [
   {"type": "condition", "concept": "Type 2 diabetes", "codes": ["SNOMED:44054006", "SNOMED:90781000119102"]},
   {"type": "opaque", "concept": "Investigator considers suitable for intensified insulin therapy", "why": "human"}]}}
```

No type 2 diabetes → not met, and the patient is ineligible. Has it → "unknown", waiting for a human to confirm. In the trial status, `opaque_pending` counts these rules that are "unknown because of a part that cannot be checked" separately from "unknown because a lab is missing".

**Example 19 Four cases that cannot be written as expressions**

```json
{"criterion_id": "NCT00000001:exc:5", "text": "Uncontrolled hypertension or other serious cardiovascular disease",
 "status": "text", "text_depends_on": ["cond:SNOMED:59621000", "cond:SNOMED:22298006", "lab:LOINC:8480-6", "lab:LOINC:8462-4"]}
{"criterion_id": "NCT00000001:exc:6", "text": "ECOG performance status > 1", "status": "unobservable"}
{"criterion_id": "NCT00000001:inc:7", "text": "Willing and able to comply with study visits", "status": "human"}
{"criterion_id": "NCT00000001:inc:8", "text": "The site must have an MRI scanner", "status": "not_patient"}
```

For `text` criteria, please write **specific keys** wherever possible (the diagnosis, lab and drug codes this criterion uses); hundreds of them are fine. Writing `*` means that any record arriving for the patient requires asking the LLM again.

## 5. Three-valued logic and missing data

The result of every node is one of "met", "not_met", "unknown".

| Node | Rule |
|---|---|
| and | Any one not met → not met; otherwise any one unknown → unknown; otherwise met |
| or | Any one met → met; otherwise any one unknown → unknown; otherwise not met |
| not | met ↔ not met; unknown stays unknown |

Rules for missing data (`Policy`, can be switched as an experiment parameter; from v1.1 each atom can also decide for itself with `if_missing`):

| Case | Default | Parameter |
|---|---|---|
| No record of this diagnosis, medication, procedure or encounter (within the window) | Not met (no record is treated as not having it) | `absent_record` |
| A "has a result" lab with no result | Not met | `absent_record` |
| A lab that compares a value or text, with no result in the window | Unknown (not tested does not mean normal) | `absent_lab` |
| The atom has `if_missing` (v1.1) | Uses the atom's own value | Takes precedence over the two above |
| A record exists but does not match, for example the diagnosis has ended, too few times, the first time is too recent | Not met | Not affected by parameters |
| Unknown birth date / sex / race / ethnicity | Unknown | |
| Lab unit does not match, no unit written, value is not a number | Unknown, with the reason stated | |

Three ready-made sets: `DEFAULT_POLICY` (the defaults above), `OPEN_WORLD` (both are unknown), `CLOSED_WORLD` (both are not met).

Units are only compared, never converted. Comparison strips leading and trailing spaces and ignores case. A strict inequality changes only the result at the boundary value itself; the unit check still comes first.

**Death**: a patient is considered dead only through a `death` event (the `death_date` in the patient table is for display only). After death:

- every criterion is evaluated at "the moment of death", and its result never changes again; no more timers are registered;
- the status of every trial is "ineligible", marked with `deceased`.

## 6. Trial-level status

Each criterion first becomes "pass / fail / pending":

| Criterion type | Met | Not met | Unknown |
|---|---|---|---|
| Inclusion | Pass | **Fail** | Pending |
| Exclusion | **Fail** | Pass | Pending |
| Cannot tell (unk) | Pending | Pending | Pending |

- Patient is dead, or there is any fail → **ineligible**
- No fail, some pending → **possibly eligible** (possible)
- All pass → **eligible**

`not_patient` does not take part. `text` is "unknown" before the LLM judges it, so it is pending; `unobservable` and `human` are always pending.
v1.1: `unobservable` and `human` are also counted separately as `to_confirm` ("to be confirmed", needs a human or another data source to decide); it is part of the pending count.
v1.1: rule criteria that are "unknown" because they contain an `opaque` part are counted separately as `opaque_pending` (also part of the pending count); those "unknown" for reasons such as a missing lab are not included. The test is whether the result's evidence has an `opaque` row (`is_opaque_unknown(result)`); when both reasons apply, it counts as `opaque_pending`.
Criteria where inclusion vs exclusion cannot be told apart do not make a trial ineligible, but need a human to look, so they are always pending, and such a trial is at most "possibly eligible".
`blocking` = number of fails + number of pending, i.e. how many items are left before "eligible". `blocking == 1` is the "only one item left" list.

## 7. Timers: when a result changes on its own

On every evaluation, each atom also reports "if no new events arrive, the earliest moment I may change":

| Atom | Moment it may change |
|---|---|
| age | The day `min` years (months) are completed; the day `max + 1` years (months) are completed |
| lab, with window | The moment the earliest result in the window leaves the window (result time + window length) |
| condition / medication, `ever` with window | End time + window length |
| `onset` / `started` | Start time + window length (with `min_count`, the count drops as a result) |
| `min_duration_days` | Start time + minimum days |
| `first_before_days` (v1.1) | Time of the earliest record + N days |
| procedure / encounter, with window | Time of the earliest record in the window + window length (count drops by one) |
| Records timed later than the evaluation time (late clock) | The time of that record |

Then the whole expression is re-evaluated moment by moment starting from the earliest of those moments, until the result really differs. So the moment given is **exact**, not just a lower bound.
Example: `or(age ≤ 17, HbA1c on target in the past 6 months)`, where HbA1c expires first and the birthday comes later. At the moment HbA1c expires the or still holds, so the next change is on the birthday.
Counts work the same way: the window has 4 occurrences and at least 3 are required; when the earliest one leaves, 3 remain and the result does not change; only when the second earliest leaves does it become "not met", and that moment is the one given.

Time conventions:

- Internal time is always integer seconds (UTC), so arithmetic has no error.
- Windows are half-open: a record at time ts is in the window when `ts ≤ now < ts + window`, and leaves at the moment `ts + window`.
- Time periods of medications and diagnoses are `[start, end)`; from the moment a drug is stopped it no longer counts as "currently using".
- Birthdays: born at 00:00 (UTC) on the birth date. A person born on February 29 becomes one year older at 00:00 on March 1 in non-leap years. The same applies when counting in months: born on January 31, 1 completed month is March 1 (February has no 31st).
- Records with "unknown start time" (only an end, no start): `first_before_days` definitely holds after "end time + N days", and is "unknown" before that.
- Safety limit: one expression tries at most 512 moments ahead; beyond that it first reports this moment, and re-evaluates once at that time before continuing. This can only make a timer fire early; it never gives a wrong result.

## 8. Dependency keys

| Key | From which events |
|---|---|
| `demo:age` | No events; timers only |
| `demo:sex`, `demo:race` (v1.1), `demo:ethnicity` (v1.1) | No events; used only when registering a patient |
| `demo:death` | `death` |
| `cond:system:code` | `condition_onset`, `condition_resolved` |
| `lab:system:code` | `observation` |
| `med:system:code` | `medication_start`, `medication_stop` |
| `proc:system:code` | `procedure` |
| `enc:system:code` | `encounter` (from v1.1 the `encounter` atom uses it) |

The keys of `rule` criteria are extracted automatically from the expression. `text` criteria have no expression, so the translation program gives a set of keys, which may include `*`:

| Form | Meaning |
|---|---|
| `lab:LOINC:4548-4` | Only this one code (best; writing several hundred for one criterion is fine, since an index lookup is one dictionary lookup) |
| `lab:LOINC:*` | Any LOINC lab |
| `cond:*` | Any diagnosis |
| `demo:age` | Age (`text` criteria have no timers unless the judge function gives a change time itself) |
| `*` | Any event (use when unsure; also the default) |

**Validation warnings (v1.1)**: a warning never makes a record invalid; it only helps the translation program count. Each warning starts with a fixed code:

| Code | Meaning |
|---|---|
| `[text_star]` | `text_depends_on` contains `*` |
| `[text_star_default]` | `text_depends_on` not written, treated as `*` |
| `[text_family]` | Contains a whole-class key such as `cond:*` |
| `[shifted_bound]` | A lab's `min` / `max` is within 0.01 of an integer, like 69.99 or 4.01 (at least two decimals, absolute value ≥ 1): most likely a strict inequality written as a slightly shifted number; it should be written as the integer plus `min_exclusive` / `max_exclusive`. Only a warning; the rule is still valid and the result does not change |

Usage: `criterion_warnings(record)`, or `parse_criterion(record, warnings=list)`, `parse_criteria(records, warnings=list)`.

Death events are handled specially: all of the patient's criteria are re-evaluated once (frozen at the moment of death), and all trials are updated.

## 9. Patient state

What `PatientState` stores: start / end boundaries of diagnoses and medications, all results of each lab code (time, value, text, unit), times of procedures and encounters, time of death. Time periods are computed from the boundaries only when needed, and cached. The whole state can be saved as JSON (numbers as lists rather than objects, which saves space), into one database row or Spark state.

Encounters were always stored (together with procedures); v1.1 only added atoms that use them, and the JSON format of the state did not change. Measured: encounters are only about 2.3% of the state size (300 patients, 31,000 encounters).

How problems in real data are handled:

| Case | Handling |
|---|---|
| The same `event_id` arrives twice | The second time does nothing |
| Late or out-of-order events | The state depends only on "which events were received", not on their order. Any amount of disorder is fine |
| A batch of events in the same second | Starts and ends in the same second are first merged and then paired: while a drug is in use, "stop the old, start the new" counts as one unbroken period; when not in use, "started then stopped" counts as a medication period of length 0 (counts as "has used", not "currently using") |
| An end without a start | Treated as "present before the record begins", with unknown start time. So "has used" holds; anything that needs the start time (minimum days) gives "unknown" |
| The same drug started repeatedly | Stacked; it ends only when all are stopped |
| Two lab results in the same second | Ordered by `event_id`, so the result is fixed |

## 10. Two engines and counters

Both engines have the same interface: `add_patient`, `process`, `process_batch`, `process_burst`, `recheck`, `advance_time`, `full_recompute`, `snapshot`, `export_patient` / `import_patient`.

- `IncrementalEngine`: looks up the dependency index and re-evaluates only the criteria whose keys match. This is our approach.
- `RecheckAllEngine`: when any event arrives for a patient, all criteria of all their candidate trials are re-evaluated. This is the baseline.

Both have timers (they can be turned off with `use_timers=False`, used for the baseline in experiment 2). `process_batch` first sorts by time and processes events at the same moment together: first it fires timers up to that moment, then updates the state, and finally evaluates each affected criterion only once.

Which (patient, trial) pairs are tracked is decided by the "candidate gate" function `gate(state, nct_id)`; by default all are tracked. `text` criteria are handed to a replaceable "judge function" `judge`, which by default always returns "unknown". `human` criteria are never handed to the judge function.

### Cascade for text criteria (v1.1, `lazy_text=True`, off by default)

When a (patient, trial) pair has already been judged "ineligible" by other criteria, asking the LLM cannot change the result. So:

1. In each round, rule criteria are evaluated first, then text criteria.
2. When the pair **is already ruled out** (the patient is dead, or there is a **fresh** failing result: inclusion not met or exclusion met, from a rule or an earlier LLM answer), text criteria that are touched are not asked, only recorded as "stale". Stale criteria count as "unknown" in the trial status.
3. When the pair is no longer ruled out (a rule result changed, a timer fired), its stale text criteria are asked again immediately in the same round, and only after that is the new status reported.
4. When a pair has several to ask, they are asked one by one in trial order; if an answer rules the pair out, the rest stay stale and are not asked.

Guarantee (proved in tests): as long as the judge function depends only on the medical record data that the criterion depends on, the **trial status** of every pair is at all times the same as with the cascade off, and the same as a full recompute from scratch. At the criterion level only "stale" text criteria may differ, and stale ones occur only in pairs that are already ruled out; for these pairs `blocking` counts stale criteria as pending.

### No more tracking after death (v1.1, `untrack_at_death=True`, off by default)

When a patient dies, each pair is reported as becoming "ineligible" as usual, and then tracking of these pairs stops quietly (results and timers are deleted, no more changes are reported), and the patient is never tracked again. It can be used together with `ignore_after_death`: the latter decides whether events after death still enter the patient state, the former decides whether there are still pairs to evaluate.

Counters (`engine.counters`):

| Counter | Meaning |
|---|---|
| `events_received` / `events_applied` / `duplicate_events` / `events_after_death` | Number of events received, actually applied, duplicates, ignored after death |
| `criterion_evaluations` | Number of criterion evaluations (the core metric) |
| `evaluations_by_status` | By criterion class: `rule` / `text` / `unobservable` / `human` |
| `evaluations_by_trigger` | By cause: `init` (registration) / `event` / `timer` (deferred text criteria count in the round that caused them) |
| `judge_calls` = `llm_calls_needed` | Number of times the judge function was actually asked |
| `text_touches` (v1.1) | Number of times a text criterion "should be asked once"; equal to `judge_calls` when the cascade is off |
| `judge_calls_avoided` (v1.1) | `text_touches - judge_calls`, saved by the cascade |
| `stale_marks` (v1.1) | Number of times touched but left stale |
| `deferred_judge_calls` (v1.1) | Number of times previously stale and later asked |
| `pairs_dropped_at_death` (v1.1) | Number of pairs no longer tracked after death |
| `evaluations_changed` | Number of times the result actually changed |
| `timers_scheduled` / `timers_fired` | Number of timers registered, fired |
| `trial_status_updates` / `status_changes` | Number of trial status recomputations, number of times the status or `blocking` actually changed |

## 11. What the format cannot express (these are classified as `text`)

| Kind | Examples |
|---|---|
| Time measured from another event | "Within 2 years after diagnosis", "at least 4 weeks after the last chemotherapy" |
| Changes and trends | "eGFR decline of more than 25% within a year" |
| Values that need unit conversion or computation | mmol/mol to %; BMI computed from height and weight |
| Relative to the upper limit of normal (ULN) | "ALT > 3 × ULN": the data has no reference ranges, **no plan to add** |
| Dose, route, course details | "Stable metformin dose ≥ 1500 mg/day" |
| Future, plans | "Planned surgery during the study" (willingness and ability go to `human`) |
| Information not in the medical record | Family history, pregnancy plans, genetic tests (classified as `unobservable` when not in the data) |

"Counts" and "age in months" from the v1 table can already be written in v1.1.

**Not done: strict age inequalities** ("> 18 years"). Age is counted in completed years, so "completed years > 18" and "≥ 18 years" differ only by the one second of the birthday, which is meaningless; clinically "> 18" almost always means "18 years and older". Translate as `"min": 18`; write 19 only when the original text clearly says "aged 19 or older".

**Also not done: "currently hospitalized"**. In our events an encounter is a point in time with no end time (the `encounter` atom counts "when they came"),
so "currently hospitalized" and "hospitalized at screening" cannot be written. Doing it would require adding end times to encounters and regenerating 26.6 million events and all replays, which is not done this time.
When translating: if the whole criterion means this → `unobservable` (the missing concept written as "current inpatient status"); if it is one item in a list → write it as
`opaque` (`why: "data"`). "Hospitalized in the past 30 days" can be written (`encounter` with `lookback_days`).

Two other known simplifications:

- The same drug stopped and restarted a few seconds later (not in the same second) counts as two periods. With `min_duration_days`, timing restarts from the second period (`first_before_days` is not affected).
- Diagnoses within one set of codes have their time periods merged and evaluated as one concept; it does not distinguish which code. `min_count` counts the merged periods.

## 12. Measurements (local machine, single thread, 2026-11-24)

All 728,000 events of 300 patients (half with type 2 diabetes) from the 5000-patient synthetic data:

| Item | Value |
|---|---|
| Patient state updates only | about 600,000 events/second |
| Rules only (11 rules of 3 handwritten trials, patients with full history) | about 206,000 per second (v1 also about 206,000) |
| Rules only (the 305 pilot rules, 100 patients) | about 190,000 per second |
| Incremental engine, 3 handwritten trials, full pipeline | about 170,000 events/second; 75,000 criterion evaluations |
| Recheck all, same as above | about 59,000 events/second; 1.32 million criterion evaluations |
| Compared with full recompute from scratch | both engines 0 inconsistencies |
| Patient state JSON | median 48 KB (46.9 KB without encounters), max 1.3 MB (dialysis patient); encounters about 2.3% |

Cascade (pilot 100 trials, 1,445 criteria, 100 patients, all 100 pairs tracked, replay 2016-11 to 2026-11, judge function always answers "unknown"):

| | Times text criteria should be asked | Times actually asked | Deferred asks | Events/second | Final trial status |
|---|---|---|---|---|---|
| Cascade off | 9.1 million | 9.1 million | 0 | about 19,000 | ineligible 5,956 / possible 3,975 / eligible 69 |
| Cascade on | 9.1 million | **4.03 million (56% fewer)** | 14,000 | about 14,000 | exactly the same |

With the cascade on there is a little more bookkeeping per event, so events/second is slightly lower; when the LLM is really asked, the calls saved are worth far more than this bookkeeping.

Hot spots: `PatientState.apply` (once per event), event-to-key conversion, index lookups, binary search in `lab` atoms; with the cascade on, also the "is this pair already ruled out" check. Rule evaluation itself is not the bottleneck.

The tests include a randomized comparison (`tests/match/test_equivalence.py`): random rules (including the new v1.1 atoms), random event streams (batches in the same second, duplicates, late arrivals, death); every 100 events the incremental engine's results are compared with a recompute from scratch and must match exactly. With timers turned off, the same test shows thousands of inconsistencies on time-dependent rules, while rules without time still match exactly.
The cascade has its own randomized comparison: the same event stream is fed to two engines with the cascade on and off; after every batch the trial status is the same, and the reported status changes are also the same; breaking the cascade (not asking again when a timer fires, trusting stale answers) is caught by this test.
