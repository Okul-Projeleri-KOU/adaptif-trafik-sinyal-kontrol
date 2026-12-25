"""Kafka topic JSON sozlesme dogrulama yardimcilari."""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

VALID_JUNCTIONS = {"K1", "K2", "K3"}
VALID_APPROACHES = {"main", "side"}
VALID_DENSITY_LEVELS = {"LOW", "MEDIUM", "HIGH"}


def load_schemas(schemas_path: Path) -> dict[str, Any]:
    with schemas_path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def _check_type(value: Any, expected_type: str) -> bool:
    if value is None:
        return False
    if expected_type == "string":
        return isinstance(value, str) and len(value) > 0
    if expected_type == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected_type == "number":
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return False
        return math.isfinite(float(value))
    return False


def validate_record(record: dict[str, Any], topic_schema: dict[str, Any]) -> list[str]:
    """Bir kaydi configs/schemas.json topic semasina gore dogrular.

    Hata yoksa bos liste dondurur.
    """
    errors: list[str] = []
    expected_fields: dict[str, str] = topic_schema["fields"]

    missing = set(expected_fields.keys()) - set(record.keys())
    extra = set(record.keys()) - set(expected_fields.keys())
    if missing:
        errors.append(f"Eksik alanlar: {sorted(missing)}")
    if extra:
        errors.append(f"Fazla alanlar: {sorted(extra)}")

    for field, expected_type in expected_fields.items():
        if field not in record:
            continue
        val = record[field]
        if not _check_type(val, expected_type):
            errors.append(
                f"Tip hatasi '{field}': beklenen={expected_type}, gelen={type(val).__name__} ({val!r})"
            )

    if "junction_id" in record and record["junction_id"] not in VALID_JUNCTIONS:
        errors.append(f"Gecersiz junction_id: {record['junction_id']!r}")
    if "approach" in record and record["approach"] not in VALID_APPROACHES:
        errors.append(f"Gecersiz approach: {record['approach']!r}")
    if "density_level" in record and record["density_level"] not in VALID_DENSITY_LEVELS:
        errors.append(f"Gecersiz density_level: {record['density_level']!r}")
    if "occupancy_pct" in record and isinstance(record["occupancy_pct"], (int, float)):
        if not (0.0 <= float(record["occupancy_pct"]) <= 100.0):
            errors.append(f"occupancy_pct 0-100 araligi disinda: {record['occupancy_pct']}")

    return errors


def validate_command_record(record: dict[str, Any], command_schema: dict[str, Any]) -> list[str]:
    """traffic.control.commands giris komutunu dogrular."""
    return validate_record(record, command_schema)


def validate_decision_record(record: dict[str, Any], decision_schema: dict[str, Any]) -> list[str]:
    """traffic.control.decisions cikis karar kaydini dogrular."""
    errors = validate_record(record, decision_schema)
    if not errors:
        if int(record["e2e_latency_ms"]) < 0:
            errors.append(f"e2e_latency_ms negatif olamaz: {record['e2e_latency_ms']}")
        if int(record["applied_ts_ms"]) < int(record["decision_ts_ms"]):
            errors.append("applied_ts_ms, decision_ts_ms degerinden kucuk olamaz")
    return errors
