#!/usr/bin/env python3
"""
Producer sozlesme dogrulama, mock Kafka ve TraCI duman testleri.

Calistirma:
  .venv/bin/python -m unittest producer/test_producer.py -v
"""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from producer.schema_validator import load_schemas, validate_record  # noqa: E402
from producer.traci_producer import (  # noqa: E402
    DEFAULT_LANE_MAP,
    DEFAULT_SCHEMAS_FILE,
    DEFAULT_TOPICS_FILE,
    DryRunMessageSink,
    TrafficProducer,
    load_lane_map,
    load_raw_topic_name,
    resolve_sumo_binary,
)


class MockKafkaSink:
    """Gercek Kafka broker yokken gonderilen (topic, key, payload) kayitlarini yakalar."""

    def __init__(self) -> None:
        self.messages: list[tuple[str, str, str]] = []
        self.flushed = False

    def send(self, topic: str, key: str, record: dict[str, Any]) -> None:
        encoded = json.dumps(record, ensure_ascii=False)
        self.messages.append((topic, key, encoded))

    def flush(self) -> None:
        self.flushed = True


class TestProducerContracts(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.lanes = load_lane_map(DEFAULT_LANE_MAP)
        cls.topic = load_raw_topic_name(DEFAULT_TOPICS_FILE)
        cls.schemas = load_schemas(DEFAULT_SCHEMAS_FILE)
        cls.raw_schema = cls.schemas[cls.topic]
        cls.sumo_bin = resolve_sumo_binary()

    def test_lane_map_and_topic_contract(self) -> None:
        self.assertEqual(self.topic, "traffic.raw.junction")
        self.assertEqual(self.raw_schema["key"], "junction_id")
        self.assertEqual(len(self.lanes), 13)
        self.assertEqual({l.junction_id for l in self.lanes}, {"K1", "K2", "K3"})
        main_cnt = sum(1 for l in self.lanes if l.approach == "main")
        side_cnt = sum(1 for l in self.lanes if l.approach == "side")
        self.assertEqual(main_cnt, 9)
        self.assertEqual(side_cnt, 4)

    def test_schema_validator_rejects_invalid_records(self) -> None:
        bad = {"run_id": "", "seed": True, "occupancy_pct": float("nan")}
        errors = validate_record(bad, self.raw_schema)
        self.assertGreater(len(errors), 0)

    def test_mock_kafka_sink_with_s1_traci(self) -> None:
        mock_sink = MockKafkaSink()
        prod = TrafficProducer(
            scenario="S1",
            seed=42,
            control_mode="fixed",
            run_id="S1_fixed_seed42_test",
            sink=mock_sink,
            topic=self.topic,
            lanes=self.lanes,
            sumo_binary=self.sumo_bin,
            max_steps=20,
        )
        summary = prod.run()
        self.assertEqual(summary["steps_executed"], 20)
        self.assertEqual(summary["messages_sent"], 20 * 13)
        self.assertTrue(mock_sink.flushed)
        self.assertEqual(len(mock_sink.messages), 260)

        seen_lanes: set[str] = set()
        seen_junctions: set[str] = set()
        for topic, key, payload in mock_sink.messages:
            self.assertEqual(topic, "traffic.raw.junction")
            rec = json.loads(payload)
            self.assertEqual(key, rec["junction_id"])
            errors = validate_record(rec, self.raw_schema)
            self.assertEqual(errors, [], f"Sema hatasi: {errors}")
            seen_lanes.add(rec["lane_id"])
            seen_junctions.add(rec["junction_id"])

        self.assertEqual(seen_junctions, {"K1", "K2", "K3"})
        self.assertEqual(len(seen_lanes), 13)

    def test_s2_and_s3_dry_run_smoke(self) -> None:
        for scenario in ("S2", "S3"):
            sink = DryRunMessageSink(self.raw_schema, sample_limit=2)
            prod = TrafficProducer(
                scenario=scenario,
                seed=42,
                control_mode="fixed",
                run_id=f"{scenario}_fixed_seed42_smoke",
                sink=sink,
                topic=self.topic,
                lanes=self.lanes,
                sumo_binary=self.sumo_bin,
                max_steps=30,
            )
            summary = prod.run()
            self.assertEqual(summary["steps_executed"], 30)
            self.assertEqual(sink.total_count, 30 * 13)
            self.assertEqual(sink.error_count, 0)
            self.assertEqual(sink.junctions_seen, {"K1", "K2", "K3"})
            self.assertEqual(len(sink.lanes_seen), 13)
            self.assertEqual(sink.approaches_seen, {"main", "side"})


if __name__ == "__main__":
    unittest.main()
