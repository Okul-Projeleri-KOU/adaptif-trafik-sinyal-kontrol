"""traffic.metrics.windowed ve traffic.control.commands JSON sema dogrulayici."""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

VALID_JUNCTIONS = {"K1", "K2", "K3"}
VALID_DENSITY_LEVELS = {"LOW", "MEDIUM", "HIGH"}


def load_schemas(schemas_path: Path) -> dict[str, Any]:
    with schemas_path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def _matches_type(value: Any, expected: str) -> bool:
    if value is None:
        return False
    if expected == "string":
        return isinstance(value, str) and len(value) > 0
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "number":
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return False
        return math.isfinite(float(value))
    return False


def validate_message(record: dict[str, Any], topic_schema: dict[str, Any]) -> list[str]:
    """Bir kaydi configs/schemas.json topic semasina gore dogrular; hata yoksa bos liste doner."""
    errors: list[str] = []
    expected_fields: dict[str, str] = topic_schema["fields"]

    missing = set(expected_fields.keys()) - set(record.keys())
    extra = set(record.keys()) - set(expected_fields.keys())
    if missing:
        errors.append(f"Eksik alanlar: {sorted(missing)}")
    if extra:
        errors.append(f"Fazla alanlar: {sorted(extra)}")

    for field_name, field_type in expected_fields.items():
        if field_name not in record:
            continue
        val = record[field_name]
        if not _matches_type(val, field_type):
            errors.append(
                f"Tip hatasi '{field_name}': beklenen={field_type}, gelen={type(val).__name__} ({val!r})"
            )

    if "junction_id" in record and record["junction_id"] not in VALID_JUNCTIONS:
        errors.append(f"Gecersiz junction_id: {record['junction_id']!r}")
    if "density_level" in record and record["density_level"] not in VALID_DENSITY_LEVELS:
        errors.append(f"Gecersiz density_level: {record['density_level']!r}")

    return errors
