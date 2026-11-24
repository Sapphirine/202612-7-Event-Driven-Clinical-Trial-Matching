"""Rule format v1: criterion records, expression trees, validation, schema.

See ``docs/design/rule_format.md`` for the design note.
"""

from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path

from .keys import code_key, event_key, key_matches, normalize_system
from .model import (
    Age,
    And,
    Condition,
    Criterion,
    Lab,
    Medication,
    Node,
    Not,
    Or,
    Procedure,
    Sex,
    derive_depends_on,
    derive_time_sensitive,
    iter_atoms,
)
from .validate import (
    RuleError,
    canonical_json,
    criterion_to_dict,
    expr_to_dict,
    parse_criteria,
    parse_criterion,
    parse_expr,
    validate_criterion,
)

SCHEMA_PATH = Path(__file__).with_name("rule_schema.json")


@lru_cache(maxsize=1)
def load_schema() -> dict:
    """The JSON Schema of rule format v1 (for LLM prompts and documentation)."""
    return json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


__all__ = [
    "Age", "And", "Condition", "Criterion", "Lab", "Medication", "Node", "Not", "Or",
    "Procedure", "Sex", "RuleError", "SCHEMA_PATH", "canonical_json", "code_key",
    "criterion_to_dict", "derive_depends_on", "derive_time_sensitive", "event_key",
    "expr_to_dict", "iter_atoms", "key_matches", "load_schema", "normalize_system",
    "parse_criteria", "parse_criterion", "parse_expr", "validate_criterion",
]
