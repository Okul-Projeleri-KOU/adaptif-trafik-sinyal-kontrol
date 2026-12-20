#!/usr/bin/env python3
"""SUMO XML ayristirici ve deney kosucu yardimci fonksiyonlari icin birim testleri."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from experiments.run_experiments import (  # noqa: E402
    build_matrix,
    load_existing_csv,
    save_summary_csv,
)
from experiments.sumo_xml_parser import (  # noqa: E402
    CLICKHOUSE_SUMMARY_COLUMNS,
    DEFAULT_LANE_MAP,
    load_lane_lookup,
    parse_queue,
    parse_run_outputs,
    parse_summary,
    parse_tripinfo,
    to_clickhouse_row,
)

SAMPLE_TRIPINFO_XML = """<?xml version="1.0" encoding="UTF-8"?>
<tripinfos>
    <tripinfo id="v1" duration="100.00" routeLength="1000.00" waitingTime="20.00" waitingCount="2"/>
    <tripinfo id="v2" duration="200.00" routeLength="1000.00" waitingTime="40.00" waitingCount="4"/>
    <tripinfo id="v3" duration="150.00" routeLength="1200.00" waitingTime="30.00" waitingCount="3"/>
</tripinfos>
"""

SAMPLE_QUEUE_XML = """<?xml version="1.0" encoding="UTF-8"?>
<queue-export>
    <data timestep="0.00">
        <lanes>
            <lane id="187029079#16_0" queueing_time="5.00" queueing_length="14.00"/>
            <lane id="1575184032#10_0" queueing_time="3.00" queueing_length="7.00"/>
            <lane id="unmonitored_lane_0" queueing_time="99.00" queueing_length="700.00"/>
        </lanes>
    </data>
    <data timestep="1.00">
        <lanes>
            <lane id="187029079#4_0" queueing_time="10.00" queueing_length="28.00"/>
            <lane id="71906036#9_0" queueing_time="6.00" queueing_length="14.00"/>
        </lanes>
    </data>
</queue-export>
"""

SAMPLE_SUMMARY_XML = """<?xml version="1.0" encoding="UTF-8"?>
<summary>
    <step time="0.00" loaded="10" inserted="5" running="5" waiting="0" ended="0" teleports="0" collisions="0"/>
    <step time="1199.00" loaded="400" inserted="400" running="12" waiting="0" ended="388" teleports="0" collisions="0"/>
</summary>
"""


class TestSumoXmlParser(unittest.TestCase):
    def test_lane_lookup_loads_13_monitored_lanes(self) -> None:
        lookup, junctions = load_lane_lookup(DEFAULT_LANE_MAP)
        self.assertEqual(junctions, ["K1", "K2", "K3"])
        self.assertEqual(len(lookup), 13)
        self.assertEqual(lookup["187029079#16_0"], ("K1", "main"))
        self.assertEqual(lookup["1575184032#10_0"], ("K1", "side"))

    def test_parse_tripinfo_metrics(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "run.tripinfo.xml"
            p.write_text(SAMPLE_TRIPINFO_XML, encoding="utf-8")
            m = parse_tripinfo(p, sim_duration_s=1200.0)

        self.assertEqual(m["completed_vehicles"], 3)
        self.assertAlmostEqual(m["avg_waiting_s"], 30.0, places=3)
        self.assertAlmostEqual(m["avg_travel_time_s"], 150.0, places=3)
        self.assertAlmostEqual(m["throughput_veh_h"], 9.0, places=2)
        # speeds: 1000/100=10, 1000/200=5, 1200/150=8 -> mean = 23/3 = 7.667
        self.assertAlmostEqual(m["avg_speed_mps"], 7.667, places=3)
        self.assertAlmostEqual(m["avg_stops"], 3.0, places=3)

    def test_parse_queue_filters_monitored_lanes_and_converts_to_vehicles(self) -> None:
        lookup, junctions = load_lane_lookup(DEFAULT_LANE_MAP)
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "run.queue.xml"
            p.write_text(SAMPLE_QUEUE_XML, encoding="utf-8")
            q = parse_queue(p, lane_lookup=lookup, junctions=junctions, sim_duration_s=2.0)

        # Adim 0: K1=14+7=21m (3.0 arac), K2=0, K3=0
        # Adim 1: K1=0, K2=28+14=42m (6.0 arac), K3=0
        # Toplam = 63m / (2 adim * 3 kavsak) = 10.5m -> 1.5 arac; maks = 42m -> 6.0 arac
        self.assertEqual(q["queue_steps"], 2)
        self.assertAlmostEqual(q["avg_queue_m"], 10.5, places=2)
        self.assertAlmostEqual(q["max_queue_m"], 42.0, places=2)
        self.assertAlmostEqual(q["avg_queue"], 1.5, places=3)
        self.assertAlmostEqual(q["max_queue"], 6.0, places=3)
        # main: (14 + 28) / 6 = 7.0m -> 1.0 arac; side: (7 + 14) / 6 = 3.5m -> 0.5 arac
        self.assertAlmostEqual(q["avg_main_queue"], 1.0, places=3)
        self.assertAlmostEqual(q["avg_side_queue"], 0.5, places=3)

    def test_parse_summary_reads_last_step(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "run.summary.xml"
            p.write_text(SAMPLE_SUMMARY_XML, encoding="utf-8")
            s = parse_summary(p)

        self.assertEqual(s["loaded_vehicles"], 400)
        self.assertEqual(s["running_at_end"], 12)
        self.assertEqual(s["ended_vehicles"], 388)
        self.assertEqual(s["teleports"], 0)
        self.assertEqual(s["collisions"], 0)

    def test_parse_run_outputs_and_clickhouse_projection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp)
            rid = "S2_adaptive_seed42"
            (out_dir / f"{rid}.tripinfo.xml").write_text(SAMPLE_TRIPINFO_XML, encoding="utf-8")
            (out_dir / f"{rid}.queue.xml").write_text(SAMPLE_QUEUE_XML, encoding="utf-8")
            (out_dir / f"{rid}.summary.xml").write_text(SAMPLE_SUMMARY_XML, encoding="utf-8")

            rec = parse_run_outputs(
                outputs_dir=out_dir,
                run_id=rid,
                scenario="S2",
                control_mode="adaptive",
                seed=42,
                sim_duration_s=1200.0,
            )
            ch_row = to_clickhouse_row(rec)
            self.assertEqual(tuple(ch_row.keys()), CLICKHOUSE_SUMMARY_COLUMNS)
            self.assertEqual(ch_row["run_id"], rid)
            self.assertEqual(ch_row["seed"], 42)
            self.assertEqual(ch_row["completed_vehicles"], 3)


class TestRunnerHelpers(unittest.TestCase):
    def test_build_matrix_18_runs(self) -> None:
        specs = build_matrix(["S1", "S2", "S3"], ["fixed", "adaptive"], [42, 100, 2026])
        self.assertEqual(len(specs), 18)
        self.assertEqual(specs[0].run_id, "S1_fixed_seed42")
        self.assertEqual(specs[-1].run_id, "S3_adaptive_seed2026")

    def test_csv_save_and_reload_sorted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "summary.csv"
            rows = {
                ("S2", "adaptive", 42): {
                    "run_id": "S2_adaptive_seed42",
                    "scenario": "S2",
                    "control_mode": "adaptive",
                    "seed": 42,
                    "avg_waiting_s": 25.4,
                    "completed_vehicles": 390,
                },
                ("S1", "fixed", 100): {
                    "run_id": "S1_fixed_seed100",
                    "scenario": "S1",
                    "control_mode": "fixed",
                    "seed": 100,
                    "avg_waiting_s": 30.8,
                    "completed_vehicles": 176,
                },
            }
            save_summary_csv(csv_path, rows)
            reloaded = load_existing_csv(csv_path)
            self.assertEqual(list(reloaded.keys()), [("S1", "fixed", 100), ("S2", "adaptive", 42)])
            self.assertEqual(reloaded[("S2", "adaptive", 42)]["run_id"], "S2_adaptive_seed42")


if __name__ == "__main__":
    unittest.main()
