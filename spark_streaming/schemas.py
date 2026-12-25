"""Spark giris/cikis semalari ve 17 kolonlu pencere sozlesme dogrulamasi."""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# traffic.raw.junction giris semasi (15 alan — configs/schemas.json ile birebir)
RAW_JUNCTION_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("scenario", StringType(), False),
        StructField("control_mode", StringType(), False),
        StructField("seed", IntegerType(), False),
        StructField("sim_time", DoubleType(), False),
        StructField("event_ts_ms", LongType(), False),
        StructField("junction_id", StringType(), False),
        StructField("lane_id", StringType(), False),
        StructField("approach", StringType(), False),
        StructField("queue_length", IntegerType(), False),
        StructField("waiting_time_s", DoubleType(), False),
        StructField("mean_speed_mps", DoubleType(), False),
        StructField("occupancy_pct", DoubleType(), False),
        StructField("vehicle_count", IntegerType(), False),
        StructField("active_plan", StringType(), False),
    ]
)

# traffic.metrics.windowed ve ClickHouse traffic.junction_metrics icin TAM 17 kolon
# NOT: ClickHouse tablosundaki 'ts' kolonu MATERIALIZED oldugu icin INSERT listesinde yer almaz.
WINDOWED_METRICS_COLUMNS: tuple[str, ...] = (
    "run_id",
    "scenario",
    "control_mode",
    "seed",
    "junction_id",
    "window_start_sim_s",
    "window_end_sim_s",
    "max_event_ts_ms",
    "spark_ts_ms",
    "record_count",
    "total_queue",
    "main_queue_sum",
    "side_queue_sum",
    "max_lane_queue",
    "avg_waiting_s",
    "avg_speed_mps",
    "avg_occupancy_pct",
)


def load_json_schemas(schemas_path: Path) -> dict[str, Any]:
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


def validate_windowed_record(record: dict[str, Any], topic_schema: dict[str, Any]) -> list[str]:
    """Bir traffic.metrics.windowed kaydini configs/schemas.json sozlesmesine gore dogrular."""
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

    if "ts" in record:
        errors.append("'ts' kolonu MATERIALIZED oldugu icin payload icinde olmamalidir")

    return errors
