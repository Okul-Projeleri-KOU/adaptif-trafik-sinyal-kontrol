#!/usr/bin/env python3
"""
Producer sozlesme dogrulama, mock Kafka ve TraCI duman testleri.

Calistirma:
  .venv/bin/python -m unittest producer/test_producer.py -v
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
import unittest
from collections import defaultdict
from pathlib import Path
from typing import Any
from unittest.mock import patch

import traci

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from decision_service.config import load_decision_config  # noqa: E402
from decision_service.decision_engine import ThresholdDecisionEngine  # noqa: E402
from producer.command_applier import (  # noqa: E402
    TraciCommandApplier,
    load_control_config,
    resolve_config_dir,
)
from producer.schema_validator import (  # noqa: E402
    load_schemas,
    validate_command_record,
    validate_decision_record,
    validate_record,
)
from producer.traci_producer import (  # noqa: E402
    DEFAULT_LANE_MAP,
    DEFAULT_SCHEMAS_FILE,
    DEFAULT_TOPICS_FILE,
    DryRunMessageSink,
    TrafficProducer,
    build_arg_parser,
    load_lane_map,
    load_raw_topic_name,
    resolve_outputs_dir,
    resolve_save_sumo_outputs,
    resolve_step_delay,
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


class TestEnvAndCliPrecedence(unittest.TestCase):
    """CLI > ENV > varsayilan oncelik sirasini ve .env.example uyumunu dogrular."""

    def test_sumo_binary_precedence(self) -> None:
        # 1. CLI her seyi ezer
        with patch.dict(os.environ, {"SUMO_BINARY": "sumo-gui"}, clear=False):
            self.assertEqual(resolve_sumo_binary("/custom/sumo"), "/custom/sumo")

        # 2. ENV (SUMO_BINARY=sumo-gui) .venv/bin/sumo tarafindan ezilmez
        with patch.dict(os.environ, {"SUMO_BINARY": "sumo-gui"}, clear=False):
            resolved = resolve_sumo_binary(None)
            self.assertTrue(
                resolved.endswith("sumo-gui"),
                f"SUMO_BINARY=sumo-gui bekleniyordu, gelen: {resolved}",
            )

        # 3. ENV tam yol verilirse aynen kullanilir
        with patch.dict(os.environ, {"SUMO_BINARY": "/opt/sumo/bin/sumo-gui"}, clear=False):
            self.assertEqual(resolve_sumo_binary(None), "/opt/sumo/bin/sumo-gui")

        # 4. ENV bos ise fallback .venv/bin/sumo veya sumo olur
        with patch.dict(os.environ, {"SUMO_BINARY": ""}, clear=False):
            resolved = resolve_sumo_binary(None)
            self.assertTrue(resolved.endswith("sumo"))

    def test_step_delay_ms_and_dry_run_precedence(self) -> None:
        with patch.dict(os.environ, {"SIM_STEP_DELAY_MS": "250"}, clear=False):
            # Normal modda ENV ms -> saniye
            self.assertAlmostEqual(resolve_step_delay(None, dry_run=False), 0.25)
            # CLI her zaman ENV'yi ezer
            self.assertAlmostEqual(resolve_step_delay(0.05, dry_run=False), 0.05)
            # Dry-run modunda CLI verilmezse 0.0 (testleri yavaslatmaz)
            self.assertAlmostEqual(resolve_step_delay(None, dry_run=True), 0.0)
            # Dry-run modunda CLI acikca verilirse CLI gecerli olur
            self.assertAlmostEqual(resolve_step_delay(0.1, dry_run=True), 0.1)

        with patch.dict(os.environ, {"SIM_STEP_DELAY_MS": ""}, clear=False):
            self.assertAlmostEqual(resolve_step_delay(None, dry_run=False), 0.0)

    def test_control_mode_and_run_id_env_and_cli(self) -> None:
        env = {
            "CONTROL_MODE": "adaptive",
            "RUN_ID": "S3_adaptive_seed100_custom",
            "SCENARIO": "S3",
            "SEED": "100",
            "SIM_DURATION_S": "600",
            "KAFKA_BOOTSTRAP": "kafka:9092",
        }
        with patch.dict(os.environ, env, clear=False):
            # ENV degerleri varsayilan olarak okunur
            args_env = build_arg_parser().parse_args([])
            self.assertEqual(args_env.mode, "adaptive")
            self.assertEqual(args_env.run_id, "S3_adaptive_seed100_custom")
            self.assertEqual(args_env.scenario, "S3")
            self.assertEqual(args_env.seed, 100)
            self.assertEqual(args_env.max_steps, 600)
            self.assertEqual(args_env.kafka_bootstrap, "kafka:9092")

            # CLI argumanlari ENV'yi ezer
            args_cli = build_arg_parser().parse_args(
                ["--mode", "fixed", "--run-id", "cli_run_1", "--scenario", "S1", "--seed", "42"]
            )
            self.assertEqual(args_cli.mode, "fixed")
            self.assertEqual(args_cli.run_id, "cli_run_1")
            self.assertEqual(args_cli.scenario, "S1")
            self.assertEqual(args_cli.seed, 42)

    def test_config_dir_and_sumo_outputs_env_precedence(self) -> None:
        # 1. CONFIG_DIR: CLI > ENV > /opt/configs > ./configs
        with patch.dict(os.environ, {"CONFIG_DIR": "/custom/env/configs"}, clear=False):
            self.assertEqual(resolve_config_dir("/cli/configs"), Path("/cli/configs"))
            self.assertEqual(resolve_config_dir(None), Path("/custom/env/configs"))

        with patch.dict(os.environ, {"CONFIG_DIR": ""}, clear=False):
            self.assertEqual(resolve_config_dir(None), PROJECT_ROOT / "configs")

        # 2. SAVE_SUMO_OUTPUTS: CLI > ENV > False
        with patch.dict(os.environ, {"SAVE_SUMO_OUTPUTS": "true"}, clear=False):
            self.assertTrue(resolve_save_sumo_outputs(None))
            self.assertFalse(resolve_save_sumo_outputs(False))
            self.assertTrue(resolve_save_sumo_outputs(True))

        with patch.dict(os.environ, {"SAVE_SUMO_OUTPUTS": ""}, clear=False):
            self.assertFalse(resolve_save_sumo_outputs(None))

        # 3. SUMO_OUTPUTS_DIR: CLI > ENV > sumo/outputs
        with patch.dict(os.environ, {"SUMO_OUTPUTS_DIR": "/tmp/custom_out"}, clear=False):
            self.assertEqual(resolve_outputs_dir("/tmp/cli_out"), Path("/tmp/cli_out"))
            self.assertEqual(resolve_outputs_dir(None), Path("/tmp/custom_out"))

        with patch.dict(os.environ, {"SUMO_OUTPUTS_DIR": "sumo/outputs/run_x"}, clear=False):
            self.assertEqual(resolve_outputs_dir(None), PROJECT_ROOT / "sumo/outputs/run_x")

        with patch.dict(os.environ, {"SUMO_OUTPUTS_DIR": ""}, clear=False):
            self.assertEqual(resolve_outputs_dir(None), PROJECT_ROOT / "sumo" / "outputs")

    def test_sumo_xml_outputs_created_via_env_dir(self) -> None:
        lanes = load_lane_map(DEFAULT_LANE_MAP)
        topic = load_raw_topic_name(DEFAULT_TOPICS_FILE)
        schemas = load_schemas(DEFAULT_SCHEMAS_FILE)
        sink = DryRunMessageSink(schemas[topic], sample_limit=1)

        with tempfile.TemporaryDirectory() as tmpdir:
            out_dir = Path(tmpdir) / "nested_outputs"
            with patch.dict(
                os.environ,
                {"SAVE_SUMO_OUTPUTS": "1", "SUMO_OUTPUTS_DIR": str(out_dir)},
                clear=False,
            ):
                prod = TrafficProducer(
                    scenario="S1",
                    seed=42,
                    control_mode="fixed",
                    run_id="S1_xml_env_test",
                    sink=sink,
                    topic=topic,
                    lanes=lanes,
                    sumo_binary=resolve_sumo_binary(),
                    max_steps=15,
                    save_sumo_outputs=resolve_save_sumo_outputs(None),
                    outputs_dir=resolve_outputs_dir(None),
                )
                prod.run()

            self.assertTrue((out_dir / "S1_xml_env_test.tripinfo.xml").exists())
            self.assertTrue((out_dir / "S1_xml_env_test.summary.xml").exists())
            self.assertTrue((out_dir / "S1_xml_env_test.queue.xml").exists())


class ScriptedCommandSource:
    """Belirli adimlarda (timeout > 0 veya 0) onceden tanimli komutlar donduren test kaynagi."""

    def __init__(self, scheduled: dict[int, list[dict[str, Any]]] | None = None) -> None:
        self.scheduled = scheduled or {}
        self.poll_calls: list[float] = []
        self._sync_call_idx = 0
        self.closed = False

    def poll_commands(self, timeout_s: float = 0.0) -> list[dict[str, Any]]:
        self.poll_calls.append(timeout_s)
        if timeout_s > 0:
            self._sync_call_idx += 1
            # Gercekci kisa bekleme (5 ms) — command_wait_ms olcumunu test etmek icin
            time.sleep(0.005)
            return list(self.scheduled.pop(self._sync_call_idx, []))
        return []

    def close(self) -> None:
        self.closed = True


class InMemoryClosedLoopBridge:
    """Test amacli bellek ici 10 sn pencere toplayici + DecisionEngine koprusu.

    Producer'in raw mesajlarini alir, 10 sn pencere dolunca ThresholdDecisionEngine ile
    komut uretir ve producer'in poll_commands() cagrisina iletir; producer'in urettigi
    traffic.control.decisions kayitlarini da dogrulamak uzere saklar.
    """

    def __init__(self, window_size_s: int = 10) -> None:
        self.window_size_s = window_size_s
        self.engine = ThresholdDecisionEngine(load_decision_config())
        self.raw_messages: list[dict[str, Any]] = []
        self.decisions: list[tuple[str, str, dict[str, Any]]] = []
        self._pending_commands: list[dict[str, Any]] = []
        self._bucket: dict[tuple[str, int], list[dict[str, Any]]] = defaultdict(list)
        self._emitted_windows: set[tuple[str, int]] = set()
        self.closed = False

    def _aggregate_and_decide(self, junction_id: str, win_idx: int, recs: list[dict[str, Any]]) -> None:
        sample = recs[0]
        main_recs = [r for r in recs if r["approach"] == "main"]
        side_recs = [r for r in recs if r["approach"] == "side"]
        main_lanes = len({r["lane_id"] for r in main_recs}) or 1
        side_lanes = len({r["lane_id"] for r in side_recs}) or 1

        main_q = round((sum(r["queue_length"] for r in main_recs) / max(1, len(main_recs))) * main_lanes, 3)
        side_q = round((sum(r["queue_length"] for r in side_recs) / max(1, len(side_recs))) * side_lanes, 3)
        now_ms = int(time.time() * 1000)

        window_metric = {
            "run_id": sample["run_id"],
            "scenario": sample["scenario"],
            "control_mode": sample["control_mode"],
            "seed": sample["seed"],
            "junction_id": junction_id,
            "window_start_sim_s": float(win_idx * self.window_size_s),
            "window_end_sim_s": float((win_idx + 1) * self.window_size_s),
            "max_event_ts_ms": max(int(r["event_ts_ms"]) for r in recs),
            "spark_ts_ms": max(now_ms, max(int(r["event_ts_ms"]) for r in recs)),
            "record_count": len(recs),
            "total_queue": round(main_q + side_q, 3),
            "main_queue_sum": main_q,
            "side_queue_sum": side_q,
            "max_lane_queue": float(max(r["queue_length"] for r in recs)),
            "avg_waiting_s": round(sum(r["waiting_time_s"] for r in recs) / len(recs), 3),
            "avg_speed_mps": round(sum(r["mean_speed_mps"] for r in recs) / len(recs), 3),
            "avg_occupancy_pct": round(sum(r["occupancy_pct"] for r in recs) / len(recs), 2),
        }
        cmd = self.engine.evaluate(window_metric)
        if cmd is not None:
            self._pending_commands.append(cmd)

    def send(self, topic: str, key: str, record: dict[str, Any]) -> None:
        if topic == "traffic.raw.junction":
            self.raw_messages.append(record)
            sim_t = float(record["sim_time"])
            # 1..10 -> pencere 0 ([0,10]), 11..20 -> pencere 1 ([10,20])
            win_idx = int((sim_t - 1.0) // self.window_size_s) if sim_t >= 1.0 else 0
            bkey = (record["junction_id"], win_idx)
            self._bucket[bkey].append(record)
        elif topic == "traffic.control.decisions":
            self.decisions.append((topic, key, dict(record)))

    def flush(self) -> None:
        # Tamamlanan pencereleri (10 adimlik) degerlendir
        for (jid, win_idx), recs in list(self._bucket.items()):
            if (jid, win_idx) in self._emitted_windows:
                continue
            steps_in_bucket = {int(r["sim_time"]) for r in recs}
            if len(steps_in_bucket) >= self.window_size_s:
                self._emitted_windows.add((jid, win_idx))
                self._aggregate_and_decide(jid, win_idx, recs)

    def poll_commands(self, timeout_s: float = 0.0) -> list[dict[str, Any]]:
        _ = timeout_s
        cmds = list(self._pending_commands)
        self._pending_commands.clear()
        return cmds

    def close(self) -> None:
        self.closed = True


class TestControlCommandsAndSyncMode(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.lanes = load_lane_map(DEFAULT_LANE_MAP)
        cls.topic = load_raw_topic_name(DEFAULT_TOPICS_FILE)
        cls.schemas = load_schemas(DEFAULT_SCHEMAS_FILE)
        cls.cmd_schema = cls.schemas["traffic.control.commands"]
        cls.dec_schema = cls.schemas["traffic.control.decisions"]
        cls.sumo_bin = resolve_sumo_binary()

    def test_command_and_decision_schemas_match_clickhouse_sink(self) -> None:
        now_ms = int(time.time() * 1000)
        cmd = {
            "run_id": "S2_adaptive_seed42",
            "junction_id": "K1",
            "sim_time_trigger": 30.0,
            "density_level": "HIGH",
            "prev_plan": "PLAN_FIXED",
            "target_plan": "PLAN_HIGH_MAIN",
            "reason": "3_consecutive_windows_high_main",
            "max_event_ts_ms": now_ms - 500,
            "spark_ts_ms": now_ms - 200,
            "decision_ts_ms": now_ms - 100,
        }
        self.assertEqual(validate_command_record(cmd, self.cmd_schema), [])

        decision = {
            "run_id": "S2_adaptive_seed42",
            "scenario": "S2",
            "control_mode": "adaptive",
            "seed": 42,
            "junction_id": "K1",
            "applied_sim_time": 30.0,
            "density_level": "HIGH",
            "prev_plan": "PLAN_FIXED",
            "new_plan": "PLAN_HIGH_MAIN",
            "reason": "3_consecutive_windows_high_main",
            "max_event_ts_ms": now_ms - 500,
            "spark_ts_ms": now_ms - 200,
            "decision_ts_ms": now_ms - 100,
            "applied_ts_ms": now_ms,
            "e2e_latency_ms": 500,
        }
        self.assertEqual(validate_decision_record(decision, self.dec_schema), [])

        # ClickHouse decision_sink kolonlariyla birebir uyum kontrolu
        signal_changes_cols = {
            "run_id", "scenario", "control_mode", "seed", "junction_id",
            "applied_sim_time", "density_level", "prev_plan", "new_plan",
            "reason", "applied_ts_ms",
        }
        system_latency_cols = {
            "run_id", "scenario", "control_mode", "seed", "junction_id",
            "applied_sim_time", "max_event_ts_ms", "spark_ts_ms",
            "decision_ts_ms", "applied_ts_ms", "e2e_latency_ms",
        }
        self.assertTrue(signal_changes_cols.issubset(decision.keys()))
        self.assertTrue(system_latency_cols.issubset(decision.keys()))

    def test_sync_mode_precedence_cli_env_yaml(self) -> None:
        with patch.dict(os.environ, {"SYNC_MODE": "false", "COMMAND_WAIT_MS": "750"}, clear=False):
            cfg_env = load_control_config()
            self.assertFalse(cfg_env.sync_mode)
            self.assertEqual(cfg_env.command_wait_ms, 750)

            cfg_cli = load_control_config(cli_sync_mode=True, cli_command_wait_ms=1500)
            self.assertTrue(cfg_cli.sync_mode)
            self.assertEqual(cfg_cli.command_wait_ms, 1500)

        with patch.dict(os.environ, {"SYNC_MODE": "", "COMMAND_WAIT_MS": ""}, clear=False):
            cfg_yaml = load_control_config()
            self.assertTrue(cfg_yaml.sync_mode)
            self.assertEqual(cfg_yaml.command_wait_ms, 2000)
            self.assertEqual(cfg_yaml.window_size_sim_s, 10)

    def test_run_id_isolation_and_fixed_mode_blocks_commands(self) -> None:
        now_ms = int(time.time() * 1000)
        wrong_run_cmd = {
            "run_id": "OTHER_RUN_999",
            "junction_id": "K1",
            "sim_time_trigger": 10.0,
            "density_level": "HIGH",
            "prev_plan": "PLAN_FIXED",
            "target_plan": "PLAN_HIGH_MAIN",
            "reason": "3_consecutive_windows_high_main",
            "max_event_ts_ms": now_ms - 300,
            "spark_ts_ms": now_ms - 100,
            "decision_ts_ms": now_ms - 50,
        }
        valid_cmd = dict(wrong_run_cmd, run_id="S1_adaptive_seed42_sync")

        # 1. fixed modda applier verilse bile komut ASLA uygulanmaz
        fixed_sink = MockKafkaSink()
        fixed_src = ScriptedCommandSource({1: [valid_cmd]})
        fixed_cfg = load_control_config(cli_sync_mode=True, cli_command_wait_ms=50)
        fixed_applier = TraciCommandApplier(
            run_id="S1_adaptive_seed42_sync",
            scenario="S1",
            control_mode="fixed",
            seed=42,
            control_cfg=fixed_cfg,
            command_source=fixed_src,
            decision_sink=fixed_sink,
            command_schema=self.cmd_schema,
            decision_schema=self.dec_schema,
        )
        fixed_prod = TrafficProducer(
            scenario="S1",
            seed=42,
            control_mode="fixed",
            run_id="S1_adaptive_seed42_sync",
            sink=fixed_sink,
            topic=self.topic,
            lanes=self.lanes,
            sumo_binary=self.sumo_bin,
            max_steps=15,
            command_applier=fixed_applier,
            sync_mode=True,
            command_wait_ms=50,
            window_size_sim_s=10,
        )
        fixed_summary = fixed_prod.run()
        self.assertIsNone(fixed_prod.command_applier)
        self.assertEqual(len(fixed_src.poll_calls), 0)
        self.assertFalse(fixed_summary["sync_mode"])

        # 2. adaptive + SYNC_MODE: farkli run_id yok sayilir, eslesen uygulanir ve wait_ms olculur
        adapt_sink = MockKafkaSink()
        adapt_src = ScriptedCommandSource({1: [wrong_run_cmd, valid_cmd]})
        adapt_cfg = load_control_config(cli_sync_mode=True, cli_command_wait_ms=50)
        adapt_applier = TraciCommandApplier(
            run_id="S1_adaptive_seed42_sync",
            scenario="S1",
            control_mode="adaptive",
            seed=42,
            control_cfg=adapt_cfg,
            command_source=adapt_src,
            decision_sink=adapt_sink,
            command_schema=self.cmd_schema,
            decision_schema=self.dec_schema,
        )
        adapt_prod = TrafficProducer(
            scenario="S1",
            seed=42,
            control_mode="adaptive",
            run_id="S1_adaptive_seed42_sync",
            sink=adapt_sink,
            topic=self.topic,
            lanes=self.lanes,
            sumo_binary=self.sumo_bin,
            max_steps=25,
            command_applier=adapt_applier,
            sync_mode=True,
            command_wait_ms=50,
            window_size_sim_s=10,
        )
        summary = adapt_prod.run()
        self.assertTrue(summary["sync_mode"])
        self.assertEqual(summary["sync_waits"], 2)  # t=10 ve t=20 pencere sinirlari
        self.assertGreater(summary["total_command_wait_ms"], 0.0)
        self.assertEqual(summary["applied_commands"], 1)
        self.assertEqual(summary["ignored_run_id_commands"], 1)
        self.assertTrue(adapt_src.closed)

        decision_msgs = [
            (t, k, json.loads(v)) for t, k, v in adapt_sink.messages if t == "traffic.control.decisions"
        ]
        self.assertEqual(len(decision_msgs), 1)
        _, key, dec = decision_msgs[0]
        self.assertEqual(key, "K1")
        self.assertEqual(dec["new_plan"], "PLAN_HIGH_MAIN")
        self.assertEqual(validate_decision_record(dec, self.dec_schema), [])


class TestClosedLoopSumoAdaptive(unittest.TestCase):
    """Gercek SUMO + TraCI uzerinde S2 ve S3 kapali cevrim entegrasyon testi."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.lanes = load_lane_map(DEFAULT_LANE_MAP)
        cls.topic = load_raw_topic_name(DEFAULT_TOPICS_FILE)
        cls.schemas = load_schemas(DEFAULT_SCHEMAS_FILE)
        cls.cmd_schema = cls.schemas["traffic.control.commands"]
        cls.dec_schema = cls.schemas["traffic.control.decisions"]
        cls.sumo_bin = resolve_sumo_binary()

    def _run_closed_loop(self, scenario: str, max_steps: int = 600) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        bridge = InMemoryClosedLoopBridge(window_size_s=10)
        ctrl_cfg = load_control_config(cli_sync_mode=True, cli_command_wait_ms=50)
        run_id = f"{scenario}_adaptive_seed42_closedloop"
        applier = TraciCommandApplier(
            run_id=run_id,
            scenario=scenario,
            control_mode="adaptive",
            seed=42,
            control_cfg=ctrl_cfg,
            command_source=bridge,
            decision_sink=bridge,
            command_schema=self.cmd_schema,
            decision_schema=self.dec_schema,
            junction_tls_map={l.junction_id: l.tls_id for l in self.lanes},
        )
        prod = TrafficProducer(
            scenario=scenario,
            seed=42,
            control_mode="adaptive",
            run_id=run_id,
            sink=bridge,
            topic=self.topic,
            lanes=self.lanes,
            sumo_binary=self.sumo_bin,
            max_steps=max_steps,
            command_applier=applier,
            sync_mode=True,
            command_wait_ms=50,
            window_size_sim_s=10,
        )

        # Carpisma ve teleport kontrolu icin TraCI adimlarini izle
        orig_step = traci.simulationStep
        collisions = 0
        teleports = 0

        def _tracked_step(*args: Any, **kwargs: Any) -> Any:
            nonlocal collisions, teleports
            res = orig_step(*args, **kwargs)
            collisions += int(traci.simulation.getCollidingVehiclesNumber())
            teleports += int(traci.simulation.getStartingTeleportNumber())
            return res

        with patch.object(traci, "simulationStep", side_effect=_tracked_step):
            summary = prod.run()

        self.assertEqual(collisions, 0, f"{scenario} kapali cevrimde carpisma olustu")
        self.assertEqual(teleports, 0, f"{scenario} kapali cevrimde teleport olustu")

        decisions = []
        for topic, key, dec in bridge.decisions:
            self.assertEqual(topic, "traffic.control.decisions")
            self.assertEqual(key, dec["junction_id"])
            self.assertEqual(validate_decision_record(dec, self.dec_schema), [])
            decisions.append(dec)

        # Raw mesajlarda active_plan'in gercekten degistigini teyit et
        observed_plans = {r["active_plan"] for r in bridge.raw_messages}
        self.assertGreater(len(observed_plans), 1, f"{scenario} aktif plan degismedi: {observed_plans}")
        return summary, decisions

    def test_s2_closed_loop_triggers_plan_high_main(self) -> None:
        summary, decisions = self._run_closed_loop("S2", max_steps=600)
        self.assertGreater(summary["applied_commands"], 0)
        applied_plans = {d["new_plan"] for d in decisions}
        self.assertIn("PLAN_HIGH_MAIN", applied_plans)

    def test_s3_closed_loop_triggers_adaptive_plan_changes(self) -> None:
        summary, decisions = self._run_closed_loop("S3", max_steps=600)
        self.assertGreater(summary["applied_commands"], 0)
        applied_plans = {d["new_plan"] for d in decisions}
        self.assertTrue(
            "PLAN_HIGH_SIDE" in applied_plans or "PLAN_HIGH_MAIN" in applied_plans,
            f"S3'te beklenen yuksek yogunluk plani tetiklenmedi: {applied_plans}",
        )


if __name__ == "__main__":
    unittest.main()
