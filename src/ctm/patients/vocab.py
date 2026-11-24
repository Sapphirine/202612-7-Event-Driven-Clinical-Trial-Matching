"""Driver-side vocabulary finishing: add grounding helper columns and write Parquet + CSV.

The vocabulary is small (a few thousand rows), so this runs in pandas/pyarrow.
"""
from __future__ import annotations

from pathlib import Path

from .codes import condition_is_disorder, semantic_tag
from .focus import focus_of
from .rxnorm_text import parse_ingredients

VOCAB_COLUMNS = [
    "kind_group", "system", "code", "display", "n_patients", "n_events", "first_year", "last_year",
    # cond
    "semantic_tag", "is_disorder", "focus",
    # lab
    "value_type", "n_numeric", "n_text", "unit", "p1", "p50", "p99",
    # med
    "ingredients", "ingredient_parse",
]
GROUP_ORDER = ["cond", "lab", "med", "proc", "enc"]


def finish_vocab(pdf):
    """pdf: pandas DataFrame from build.build_vocab_base(...).toPandas()."""
    import pandas as pd

    pdf = pdf.copy()
    cond = pdf["kind_group"] == "cond"
    med = pdf["kind_group"] == "med"
    pdf["semantic_tag"] = [semantic_tag(d) if c and s != "ICD10" else None
                           for d, s, c in zip(pdf["display"], pdf["system"], cond)]
    pdf["is_disorder"] = pd.array([condition_is_disorder(s, k, d) if c else None
                                   for s, k, d, c in zip(pdf["system"], pdf["code"], pdf["display"], cond)],
                                  dtype="boolean")
    pdf["focus"] = [(focus_of(s, k, d) or None) if c else None
                    for s, k, d, c in zip(pdf["system"], pdf["code"], pdf["display"], cond)]
    parsed = [parse_ingredients(d) if m else (None, None) for d, m in zip(pdf["display"], med)]
    pdf["ingredients"] = [p[0] for p in parsed]
    pdf["ingredient_parse"] = [p[1] for p in parsed]
    pdf["_g"] = pdf["kind_group"].map({g: i for i, g in enumerate(GROUP_ORDER)})
    pdf = pdf.sort_values(["_g", "n_patients", "n_events", "system", "code"],
                          ascending=[True, False, False, True, True]).drop(columns="_g")
    return pdf[VOCAB_COLUMNS].reset_index(drop=True)


def write_vocab(pdf, out_dir: Path) -> dict:
    import pyarrow as pa
    import pyarrow.parquet as pq

    out_dir.mkdir(parents=True, exist_ok=True)
    for f in out_dir.glob("*"):
        if f.is_file():
            f.unlink()
    schema = pa.schema([
        ("kind_group", pa.string()), ("system", pa.string()), ("code", pa.string()), ("display", pa.string()),
        ("n_patients", pa.int64()), ("n_events", pa.int64()), ("first_year", pa.int32()), ("last_year", pa.int32()),
        ("semantic_tag", pa.string()), ("is_disorder", pa.bool_()), ("focus", pa.list_(pa.string())),
        ("value_type", pa.string()), ("n_numeric", pa.int64()), ("n_text", pa.int64()), ("unit", pa.string()),
        ("p1", pa.float64()), ("p50", pa.float64()), ("p99", pa.float64()),
        ("ingredients", pa.list_(pa.string())), ("ingredient_parse", pa.string()),
    ])
    table = pa.Table.from_pandas(pdf, schema=schema, preserve_index=False)
    pq.write_table(table, out_dir / "vocab.parquet", compression="snappy")

    group_cols = {
        "cond": ["semantic_tag", "is_disorder", "focus"],
        "lab": ["value_type", "n_numeric", "n_text", "unit", "p1", "p50", "p99"],
        "med": ["ingredients", "ingredient_parse"],
        "proc": [],
        "enc": [],
    }
    base = ["kind_group", "system", "code", "display", "n_patients", "n_events", "first_year", "last_year"]
    sizes = {}
    for g in GROUP_ORDER:
        sub = pdf[pdf["kind_group"] == g][base + group_cols[g]].copy()
        for col in ("ingredients", "focus"):
            if col in sub:
                sub[col] = sub[col].map(lambda x: "; ".join(x) if x is not None and len(x) else "")
        sub.to_csv(out_dir / f"vocab_{g}.csv", index=False, encoding="utf-8", lineterminator="\n")
        sizes[g] = int(len(sub))
    return sizes
