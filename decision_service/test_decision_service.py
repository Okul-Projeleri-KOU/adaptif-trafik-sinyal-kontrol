#!/usr/bin/env python3
"""
Karar servisi (decision_service/) birim ve sozlesme dogrulama testleri.

Calistirma:
  .venv/bin/python -m unittest decision_service/test_decision_service.py -v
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

from decision_service.config import load_decision_config  # noqa: E402
from decision_service.decision_engine import ThresholdDecisionEngine  # noqa: E402
from decision_service.schema_validator import load_schemas, validate_message  # noqa: E402
from decision_service.service import DecisionService, DryRunCommandPublisher  # noqa: E402


def _make_window(
    window_end_sim_s: float,
    main_q: float,
    side_q: float,
    occ: float = 40.0,
    speed: float = 8.0,
    junction_id: str = "K1",
    run_id: str = "S2_adaptive_seed42",
    scenario: str = "S2",
    control_mode: str = "adaptive",
    seed: int = 42,
    record_count: int = 50,
    spark_ts_ms: int = 1797400000500,
) -> dict[str, Any]:
    total_q = round(main_q + side_q, 3)
    return {
        "run_id": run_id,
        "scenario": scenario,
        "control_mode": control_mode,
        "seed": seed,
        "junction_id": junction_id,
        "window_start_sim_s": float(window_end_sim_s - 10.0),
        "window_end_sim_s": float(window_end_sim_s),
        "max_event_ts_ms": spark_ts_ms - 300,
        "spark_ts_ms": spark_ts_ms,
        "record_count": record_count,
        "total_queue": total_q,
        "main_queue_sum": float(main_q),
        "side_queue_sum": float(side_q),
        "max_lane_queue": float(max(main_q, side_q)),
        "avg_waiting_s": 25.0,
        "avg_speed_mps": float(speed),
        "avg_occupancy_pct": float(occ),
    }


class TestDecisionService(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.cfg = load_decision_config(config_dir=str(PROJECT_ROOT / "configs"))
        cls.schemas = load_schemas(PROJECT_ROOT / "configs" / "schemas.json")
        cls.cmd_schema = cls.schemas["traffic.control.commands"]

    def test_1_config_loads_yaml_contracts(self) -> None:
        self.assertEqual(self.cfg.input_topic, "traffic.metrics.windowed")
        self.assertEqual(self.cfg.output_topic, "traffic.control.commands")
        self.assertEqual(self.cfg.consecutive_windows_up, 3)
        self.assertEqual(self.cfg.consecutive_windows_down, 2)
        self.assertEqual(self.cfg.cooldown_sim_s, 40.0)
        self.assertEqual(self.cfg.thresholds.high_enter_queue_sum, 12.0)
        self.assertEqual(self.cfg.thresholds.high_enter_occupancy_pct, 65.0)
        self.assertEqual(self.cfg.thresholds.high_enter_max_speed_mps, 5.0)
        self.assertEqual(self.cfg.thresholds.high_exit_queue_sum, 7.0)
        self.assertEqual(self.cfg.thresholds.high_exit_occupancy_pct, 45.0)
        self.assertEqual(self.cfg.thresholds.medium_enter_queue_sum, 6.0)
        self.assertEqual(self.cfg.thresholds.medium_enter_occupancy_pct, 35.0)
        self.assertEqual(self.cfg.thresholds.medium_exit_queue_sum, 3.0)
        self.assertEqual(self.cfg.thresholds.medium_exit_occupancy_pct, 20.0)
        self.assertEqual(self.cfg.plans.low, "PLAN_LOW")
        self.assertEqual(self.cfg.plans.medium, "PLAN_MEDIUM")
        self.assertEqual(self.cfg.plans.high_main, "PLAN_HIGH_MAIN")
        self.assertEqual(self.cfg.plans.high_side, "PLAN_HIGH_SIDE")

    def test_2_consecutive_windows_up_requires_3(self) -> None:
        engine = ThresholdDecisionEngine(self.cfg)
        # 1. ve 2. ardisik HIGH penceresinde komut YOK
        self.assertIsNone(engine.evaluate(_make_window(10.0, main_q=13.0, side_q=2.0, occ=70.0, speed=4.0)))
        self.assertIsNone(engine.evaluate(_make_window(20.0, main_q=14.0, side_q=2.0, occ=72.0, speed=3.8)))
        # 3. ardisik HIGH penceresinde komut VAR
        cmd = engine.evaluate(_make_window(30.0, main_q=15.0, side_q=2.0, occ=74.0, speed=3.5))
        self.assertIsNotNone(cmd)
        assert cmd is not None
        self.assertEqual(cmd["density_level"], "HIGH")
        self.assertEqual(cmd["prev_plan"], "PLAN_FIXED")
        self.assertEqual(cmd["target_plan"], "PLAN_HIGH_MAIN")
        self.assertEqual(cmd["sim_time_trigger"], 30.0)
        self.assertEqual(validate_message(cmd, self.cmd_schema), [])

    def test_3_hysteresis_middle_band_and_down_requires_2(self) -> None:
        engine = ThresholdDecisionEngine(self.cfg)
        # t=30'da HIGH'a cik
        for t in (10.0, 20.0, 30.0):
            cmd = engine.evaluate(_make_window(t, main_q=13.0, side_q=2.0, occ=70.0, speed=4.0))
        self.assertIsNotNone(cmd)

        # Cooldown'i gec (t=70) ama ara bantta kal (queue=9.0 > 7.0, occ=52.0 > 45.0): seviye korunur
        self.assertIsNone(engine.evaluate(_make_window(70.0, main_q=7.0, side_q=2.0, occ=52.0, speed=8.0)))
        self.assertIsNone(engine.evaluate(_make_window(80.0, main_q=6.5, side_q=2.0, occ=50.0, speed=8.5)))
        self.assertEqual(engine.get_state("S2_adaptive_seed42", "K1").current_level, "HIGH")

        # 1. alt bant penceresinde (queue=5.0 <= 7.0, occ=30.0 <= 45.0) dusus YOK
        self.assertIsNone(engine.evaluate(_make_window(90.0, main_q=3.5, side_q=1.5, occ=30.0, speed=10.0)))
        # 2. ardisik alt bant penceresinde MEDIUM'a dusus VAR
        down_cmd = engine.evaluate(_make_window(100.0, main_q=3.5, side_q=1.5, occ=30.0, speed=10.0))
        self.assertIsNotNone(down_cmd)
        assert down_cmd is not None
        self.assertEqual(down_cmd["density_level"], "MEDIUM")
        self.assertEqual(down_cmd["prev_plan"], "PLAN_HIGH_MAIN")
        self.assertEqual(down_cmd["target_plan"], "PLAN_MEDIUM")
        self.assertEqual(validate_message(down_cmd, self.cmd_schema), [])

    def test_4_cooldown_blocks_under_40s_and_allows_at_40s(self) -> None:
        engine = ThresholdDecisionEngine(self.cfg)
        # t=30'da HIGH'a gec
        for t in (10.0, 20.0, 30.0):
            engine.evaluate(_make_window(t, main_q=14.0, side_q=1.0, occ=70.0, speed=4.0))

        # t=40, 50, 60 -> 30s icinde (< 40s cooldown) 2+ alt bant penceresi gelse bile ENGELLENIR
        self.assertIsNone(engine.evaluate(_make_window(40.0, main_q=3.0, side_q=1.0, occ=25.0, speed=11.0)))
        self.assertIsNone(engine.evaluate(_make_window(50.0, main_q=3.0, side_q=1.0, occ=25.0, speed=11.0)))
        self.assertIsNone(engine.evaluate(_make_window(60.0, main_q=3.0, side_q=1.0, occ=25.0, speed=11.0)))

        # t=70 -> 70 - 30 = 40.0s >= cooldown_sim_s -> komut URETILIR
        cmd = engine.evaluate(_make_window(70.0, main_q=3.0, side_q=1.0, occ=25.0, speed=11.0))
        self.assertIsNotNone(cmd)
        assert cmd is not None
        self.assertEqual(cmd["target_plan"], "PLAN_MEDIUM")
        self.assertEqual(cmd["sim_time_trigger"], 70.0)

    def test_5_direction_selection_and_high_shift(self) -> None:
        engine = ThresholdDecisionEngine(self.cfg)
        # Yan yol baskin (side > main) -> PLAN_HIGH_SIDE
        for t in (10.0, 20.0):
            self.assertIsNone(engine.evaluate(_make_window(t, main_q=3.0, side_q=11.0, occ=68.0, speed=4.5, junction_id="K2")))
        side_cmd = engine.evaluate(_make_window(30.0, main_q=3.0, side_q=12.0, occ=70.0, speed=4.2, junction_id="K2"))
        self.assertIsNotNone(side_cmd)
        assert side_cmd is not None
        self.assertEqual(side_cmd["target_plan"], "PLAN_HIGH_SIDE")

        # Cooldown (40s) sonrasi 3 ardisik pencerede ana yol baskinlasirsa PLAN_HIGH_MAIN'e gecer
        self.assertIsNone(engine.evaluate(_make_window(70.0, main_q=13.0, side_q=2.0, occ=70.0, speed=4.0, junction_id="K2")))
        self.assertIsNone(engine.evaluate(_make_window(80.0, main_q=14.0, side_q=2.0, occ=71.0, speed=3.9, junction_id="K2")))
        shift_cmd = engine.evaluate(_make_window(90.0, main_q=15.0, side_q=2.0, occ=73.0, speed=3.8, junction_id="K2"))
        self.assertIsNotNone(shift_cmd)
        assert shift_cmd is not None
        self.assertEqual(shift_cmd["prev_plan"], "PLAN_HIGH_SIDE")
        self.assertEqual(shift_cmd["target_plan"], "PLAN_HIGH_MAIN")
        self.assertEqual(validate_message(shift_cmd, self.cmd_schema), [])

    def test_6_empty_window_low_speed_does_not_false_trigger_high(self) -> None:
        engine = ThresholdDecisionEngine(self.cfg)
        for t in (10.0, 20.0, 30.0, 40.0):
            cmd = engine.evaluate(_make_window(t, main_q=0.0, side_q=0.0, occ=0.0, speed=0.0, record_count=50))
            self.assertIsNone(cmd)
        self.assertEqual(engine.get_state("S2_adaptive_seed42", "K1").current_level, "LOW")

    def test_7_junction_run_id_isolation_and_fixed_mode_skip(self) -> None:
        publisher = DryRunCommandPublisher()
        service = DecisionService(cfg=self.cfg, publisher=publisher)

        # K1 icin 2 HIGH pencere, K2 icin 1 HIGH pencere -> birbirini etkilememeli
        service.process_metric(_make_window(10.0, main_q=14.0, side_q=1.0, occ=70.0, junction_id="K1"))
        service.process_metric(_make_window(20.0, main_q=14.0, side_q=1.0, occ=70.0, junction_id="K1"))
        service.process_metric(_make_window(20.0, main_q=14.0, side_q=1.0, occ=70.0, junction_id="K2"))
        # Farkli run_id K1'in sayacini tamamlamamali
        service.process_metric(_make_window(30.0, main_q=14.0, side_q=1.0, occ=70.0, junction_id="K1", run_id="S2_adaptive_seed100"))
        self.assertEqual(len(publisher.published), 0)

        # fixed modda 4 ardisik HIGH pencere gelse bile komut URETILMEZ
        for t in (10.0, 20.0, 30.0, 40.0):
            service.process_metric(
                _make_window(t, main_q=18.0, side_q=2.0, occ=80.0, control_mode="fixed", run_id="S2_fixed_seed42")
            )
        self.assertEqual(service.skipped_fixed_count, 4)
        self.assertEqual(len(publisher.published), 0)

        # K1'in kendi run_id'si icin 3. pencere -> simdi komut uretilir
        cmd = service.process_metric(_make_window(30.0, main_q=15.0, side_q=1.0, occ=72.0, junction_id="K1"))
        self.assertIsNotNone(cmd)
        self.assertEqual(len(publisher.published), 1)
        topic, key, payload = publisher.published[0]
        self.assertEqual(topic, "traffic.control.commands")
        self.assertEqual(key, "K1")
        self.assertGreaterEqual(payload["decision_ts_ms"], payload["spark_ts_ms"])
        self.assertEqual(validate_message(payload, self.cmd_schema), [])

    def test_8_offline_jsonl_processing_and_schema(self) -> None:
        publisher = DryRunCommandPublisher()
        service = DecisionService(cfg=self.cfg, publisher=publisher)
        windows = [
            _make_window(10.0, main_q=13.0, side_q=2.0, occ=68.0, speed=4.2, junction_id="K1"),
            _make_window(20.0, main_q=14.0, side_q=2.0, occ=70.0, speed=4.0, junction_id="K1"),
            _make_window(30.0, main_q=15.0, side_q=2.0, occ=72.0, speed=3.8, junction_id="K1"),
        ]
        with tempfile.TemporaryDirectory() as tmpdir:
            jsonl_path = Path(tmpdir) / "sample.jsonl"
            jsonl_path.write_text("\n".join(json.dumps(w) for w in windows) + "\n", encoding="utf-8")
            cmds = service.process_jsonl_file(jsonl_path)

        self.assertEqual(len(cmds), 1)
        self.assertEqual(cmds[0]["target_plan"], "PLAN_HIGH_MAIN")
        self.assertEqual(validate_message(cmds[0], self.cmd_schema), [])


if __name__ == "__main__":
    unittest.main()
