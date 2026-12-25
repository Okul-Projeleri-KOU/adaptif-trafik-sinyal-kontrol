#!/usr/bin/env python3
"""
Spark Structured Streaming birim ve sozlesme dogrulama testleri.

Calistirma:
  .venv/bin/python -m unittest spark_streaming/test_spark_streaming.py -v
"""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark_streaming.aggregator import build_windowed_metrics  # noqa: E402
from spark_streaming.config import (  # noqa: E402
    DEFAULT_JUNCTION_LANE_COUNTS,
    load_streaming_config,
)
from spark_streaming.schemas import (  # noqa: E402
    RAW_JUNCTION_SCHEMA,
    WINDOWED_METRICS_COLUMNS,
    load_json_schemas,
    validate_windowed_record,
)
from spark_streaming.sinks import (  # noqa: E402
    ClickHouseMetricsSink,
    DualBatchWriter,
    row_to_windowed_dict,
)
from spark_streaming.streaming_job import create_spark_session, prepare_checkpoint_dir  # noqa: E402


class MockKafkaWindowedWriter:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, dict[str, Any]]] = []

    def write_records(self, topic: str, records: list[dict[str, Any]]) -> int:
        for rec in records:
            self.calls.append((topic, rec["junction_id"], dict(rec)))
        return len(records)

    def close(self) -> None:
        pass


class MockClickHouseClient:
    def __init__(self) -> None:
        self.inserts: list[dict[str, Any]] = []

    def insert(
        self,
        table: str,
        data: list[list[Any]],
        column_names: list[str],
        database: str = "traffic",
    ) -> None:
        self.inserts.append(
            {
                "table": table,
                "database": database,
                "column_names": list(column_names),
                "data": [list(r) for r in data],
            }
        )

    def close(self) -> None:
        pass


def _build_synthetic_raw_events(
    run_id: str = "S2_adaptive_seed42",
    scenario: str = "S2",
    control_mode: str = "adaptive",
    seed: int = 42,
    start_s: int = 0,
    end_s: int = 35,
) -> list[dict[str, Any]]:
    """Producer'in Alanya 13 seritli ciktisina birebir benzeyen ornek olaylar uretir."""
    lanes = [
        # K1: 4 main, 1 side
        ("K1", "187029079#16_0", "main", 3),
        ("K1", "187029079#16_1", "main", 3),
        ("K1", "73067810#7_0", "main", 4),
        ("K1", "73067810#7_1", "main", 4),
        ("K1", "1575184032#10_0", "side", 2),
        # K2: 3 main, 2 side
        ("K2", "187029079#4_0", "main", 5),
        ("K2", "187029079#4_1", "main", 4),
        ("K2", "72037277#7_0", "main", 3),
        ("K2", "71906036#9_0", "side", 1),
        ("K2", "71906036#9_1", "side", 2),
        # K3: 2 main, 1 side
        ("K3", "72037277#12_0", "main", 6),
        ("K3", "904454958#0_0", "main", 5),
        ("K3", "37136413#9_0", "side", 1),
    ]
    base_ts_ms = 1797300000000
    events: list[dict[str, Any]] = []
    for sim_s in range(start_s, end_s):
        for jid, lid, approach, q_len in lanes:
            events.append(
                {
                    "run_id": run_id,
                    "scenario": scenario,
                    "control_mode": control_mode,
                    "seed": seed,
                    "sim_time": float(sim_s),
                    "event_ts_ms": base_ts_ms + sim_s * 1000 + 50,
                    "junction_id": jid,
                    "lane_id": lid,
                    "approach": approach,
                    "queue_length": q_len,
                    "waiting_time_s": float(q_len) * 4.5,
                    "mean_speed_mps": max(1.5, 14.0 - float(q_len) * 1.5),
                    "occupancy_pct": min(95.0, float(q_len) * 12.0),
                    "vehicle_count": q_len + 1,
                    "active_plan": "PLAN_MEDIUM",
                }
            )
    return events


class TestSparkStreamingPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = create_spark_session("test-adaptive-traffic-spark", driver_memory="1g")
        cls.cfg = load_streaming_config(config_dir=str(PROJECT_ROOT / "configs"))
        cls.schemas = load_json_schemas(PROJECT_ROOT / "configs" / "schemas.json")
        cls.windowed_schema = cls.schemas["traffic.metrics.windowed"]

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_config_loads_yaml_contracts(self) -> None:
        self.assertEqual(self.cfg.raw_topic, "traffic.raw.junction")
        self.assertEqual(self.cfg.windowed_topic, "traffic.metrics.windowed")
        self.assertEqual(self.cfg.window_size_sim_s, 10)
        self.assertEqual(self.cfg.watermark_sim_s, 5)
        self.assertEqual(self.cfg.junction_lane_counts, DEFAULT_JUNCTION_LANE_COUNTS)

    def test_windowing_schema_timezone_and_queue_math(self) -> None:
        events = _build_synthetic_raw_events(start_s=0, end_s=35)
        raw_df = self.spark.createDataFrame(events, schema=RAW_JUNCTION_SCHEMA)

        windowed_df = build_windowed_metrics(
            raw_df=raw_df,
            window_size_sim_s=10,
            watermark_sim_s=5,
            junction_lane_counts=self.cfg.junction_lane_counts,
        )
        rows = windowed_df.orderBy("window_start_sim_s", "junction_id").collect()

        # 4 pencere ([0,10), [10,20), [20,30), [30,40)) x 3 kavsak = 12 satir
        self.assertEqual(len(rows), 12)

        starts = sorted({float(r["window_start_sim_s"]) for r in rows})
        ends = sorted({float(r["window_end_sim_s"]) for r in rows})
        self.assertEqual(starts, [0.0, 10.0, 20.0, 30.0])
        self.assertEqual(ends, [10.0, 20.0, 30.0, 40.0])

        # Beklenen saniye basina ortalama kuyruklar (10 kat sismemis!)
        # K1: main = 3+3+4+4 = 14.0, side = 2.0, total = 16.0
        # K2: main = 5+4+3 = 12.0, side = 1+2 = 3.0, total = 15.0
        # K3: main = 6+5 = 11.0, side = 1.0, total = 12.0
        expected_queues = {
            "K1": (14.0, 2.0, 16.0, 4.0),
            "K2": (12.0, 3.0, 15.0, 5.0),
            "K3": (11.0, 1.0, 12.0, 6.0),
        }

        sample_ts = 1797300050123
        for row in rows:
            rec = row_to_windowed_dict(row, spark_ts_ms=sample_ts)
            errors = validate_windowed_record(rec, self.windowed_schema)
            self.assertEqual(errors, [], f"Sema hatasi: {errors}")

            exp_m, exp_s, exp_t, exp_max = expected_queues[rec["junction_id"]]
            self.assertAlmostEqual(rec["main_queue_sum"], exp_m, places=3)
            self.assertAlmostEqual(rec["side_queue_sum"], exp_s, places=3)
            self.assertAlmostEqual(rec["total_queue"], exp_t, places=3)
            self.assertAlmostEqual(
                rec["total_queue"],
                rec["main_queue_sum"] + rec["side_queue_sum"],
                places=3,
            )
            self.assertAlmostEqual(rec["max_lane_queue"], exp_max, places=3)

            # Tam 10 sn pencerelerde (0, 10, 20) kayit sayisi: K1=50, K2=50, K3=30
            if rec["window_start_sim_s"] < 30.0:
                expected_cnt = 50 if rec["junction_id"] in ("K1", "K2") else 30
                self.assertEqual(rec["record_count"], expected_cnt)

    def test_target_run_id_filter(self) -> None:
        ev1 = _build_synthetic_raw_events(run_id="S2_adaptive_seed42", start_s=0, end_s=10)
        ev2 = _build_synthetic_raw_events(run_id="S1_fixed_seed100", scenario="S1", control_mode="fixed", seed=100, start_s=0, end_s=10)
        raw_df = self.spark.createDataFrame(ev1 + ev2, schema=RAW_JUNCTION_SCHEMA)

        filtered_df = build_windowed_metrics(
            raw_df=raw_df,
            window_size_sim_s=10,
            watermark_sim_s=5,
            target_run_id="S2_adaptive_seed42",
            junction_lane_counts=self.cfg.junction_lane_counts,
        )
        rows = filtered_df.collect()
        self.assertEqual(len(rows), 3)
        self.assertEqual({r["run_id"] for r in rows}, {"S2_adaptive_seed42"})

    def test_foreach_batch_dual_sink_kafka_and_clickhouse(self) -> None:
        events = _build_synthetic_raw_events(start_s=0, end_s=20)
        raw_df = self.spark.createDataFrame(events, schema=RAW_JUNCTION_SCHEMA)
        windowed_df = build_windowed_metrics(
            raw_df=raw_df,
            window_size_sim_s=10,
            watermark_sim_s=5,
            junction_lane_counts=self.cfg.junction_lane_counts,
        )

        mock_kafka = MockKafkaWindowedWriter()
        mock_ch_client = MockClickHouseClient()
        ch_sink = ClickHouseMetricsSink(
            host="localhost",
            port=8123,
            database="traffic",
            client=mock_ch_client,
        )
        writer = DualBatchWriter(
            windowed_topic="traffic.metrics.windowed",
            kafka_writer=mock_kafka,
            clickhouse_writer=ch_sink,
        )

        # 1. Dolu batch yazimi
        writer(windowed_df, batch_id=1)
        self.assertEqual(writer.total_batches, 1)
        self.assertEqual(writer.total_records, 6)

        # Kafka kontrolu
        self.assertEqual(len(mock_kafka.calls), 6)
        for topic, key, rec in mock_kafka.calls:
            self.assertEqual(topic, "traffic.metrics.windowed")
            self.assertEqual(key, rec["junction_id"])
            self.assertGreater(rec["spark_ts_ms"], 1_700_000_000_000)
            self.assertEqual(validate_windowed_record(rec, self.windowed_schema), [])

        # ClickHouse kontrolu (tam 17 kolon, 'ts' kesinlikle yok!)
        self.assertEqual(len(mock_ch_client.inserts), 1)
        ins = mock_ch_client.inserts[0]
        self.assertEqual(ins["table"], "junction_metrics")
        self.assertEqual(ins["database"], "traffic")
        self.assertEqual(ins["column_names"], list(WINDOWED_METRICS_COLUMNS))
        self.assertEqual(len(ins["column_names"]), 17)
        self.assertNotIn("ts", ins["column_names"])
        self.assertEqual(len(ins["data"]), 6)

        # 2. Bos batch atlanmali
        empty_df = windowed_df.limit(0)
        writer(empty_df, batch_id=2)
        self.assertEqual(writer.total_batches, 1)
        self.assertEqual(len(mock_kafka.calls), 6)
        self.assertEqual(len(mock_ch_client.inserts), 1)

    def test_checkpoint_reset(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            cp = Path(tmpdir) / "cp"
            cp.mkdir()
            stale_file = cp / "old_state.txt"
            stale_file.write_text("stale", encoding="utf-8")
            prepare_checkpoint_dir(str(cp), reset_checkpoint=True)
            self.assertTrue(cp.exists())
            self.assertFalse(stale_file.exists())


if __name__ == "__main__":
    unittest.main()
