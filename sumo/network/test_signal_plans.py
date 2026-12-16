#!/usr/bin/env python3
"""
K1, K2, K3 sinyal planlari (sumo/network/tls_plans.add.xml) icin
XML yapi, baz plan, canli TraCI setProgram gecis, S3 birlikte calisma
ve yon etkinligi dogrulama testleri.

Calistirma:
  .venv/bin/python sumo/network/test_signal_plans.py -v
"""

from __future__ import annotations

import json
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

import traci
import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
NET_FILE = PROJECT_ROOT / "sumo" / "network" / "corridor.net.xml"
PLANS_FILE = PROJECT_ROOT / "sumo" / "network" / "tls_plans.add.xml"
LANE_MAP_FILE = PROJECT_ROOT / "sumo" / "network" / "lane_map.json"
THRESHOLDS_FILE = PROJECT_ROOT / "configs" / "thresholds.yaml"
SCENARIOS_DIR = PROJECT_ROOT / "sumo" / "scenarios"
SUMO_BIN = str(PROJECT_ROOT / ".venv" / "bin" / "sumo")

JUNCTIONS = ("K1", "K2", "K3")
TRANSITION_SEQUENCE = (
    "PLAN_LOW",
    "PLAN_MEDIUM",
    "PLAN_HIGH_MAIN",
    "PLAN_HIGH_SIDE",
    "PLAN_FIXED",
)


def _measure_avg_approach_queues(
    scenario: str,
    seed: int,
    plan_id: str,
    window_start_s: int = 250,
    window_end_s: int = 850,
) -> tuple[float, float, int, int]:
    """Belirli planla kosumda [window_start_s, window_end_s) araliginda
    saniye basina ortalama (main_queue, side_queue, collisions, teleports) doner.
    """
    with LANE_MAP_FILE.open("r", encoding="utf-8") as fh:
        lmap = json.load(fh)
    main_lanes = [
        l["lane_id"]
        for j in lmap["junctions"].values()
        for l in j["lanes"]
        if l["approach"] == "main"
    ]
    side_lanes = [
        l["lane_id"]
        for j in lmap["junctions"].values()
        for l in j["lanes"]
        if l["approach"] == "side"
    ]

    sumocfg = SCENARIOS_DIR / f"{scenario}_seed{seed}.sumocfg"
    traci.start([SUMO_BIN, "-c", str(sumocfg), "--no-warnings", "true"])
    main_sum = 0.0
    side_sum = 0.0
    sample_steps = 0
    collisions = 0
    teleports = 0
    try:
        for jid in JUNCTIONS:
            traci.trafficlight.setProgram(jid, plan_id)
        for step in range(1, window_end_s + 1):
            traci.simulationStep()
            collisions += int(traci.simulation.getCollidingVehiclesNumber())
            teleports += int(traci.simulation.getStartingTeleportNumber())
            if step >= window_start_s:
                main_sum += sum(int(traci.lane.getLastStepHaltingNumber(l)) for l in main_lanes)
                side_sum += sum(int(traci.lane.getLastStepHaltingNumber(l)) for l in side_lanes)
                sample_steps += 1
    finally:
        traci.close(False)

    return (
        round(main_sum / max(1, sample_steps), 2),
        round(side_sum / max(1, sample_steps), 2),
        collisions,
        teleports,
    )


class TestSignalPlans(unittest.TestCase):
    def test_1_xml_structure_and_safety_phases(self) -> None:
        with THRESHOLDS_FILE.open("r", encoding="utf-8") as fh:
            thresholds_cfg = yaml.safe_load(fh)
        expected_adaptive = set(thresholds_cfg["plans"].values())
        expected_all = expected_adaptive | {"PLAN_FIXED"}

        net_root = ET.parse(NET_FILE).getroot()
        plans_root = ET.parse(PLANS_FILE).getroot()

        for jid in JUNCTIONS:
            base_tl = net_root.find(f'./tlLogic[@id="{jid}"]')
            self.assertIsNotNone(base_tl, f"corridor.net.xml icinde {jid} bulunamadi")
            base_phases = base_tl.findall("phase")
            base_states = [p.attrib["state"] for p in base_phases]
            base_durs = [float(p.attrib["duration"]) for p in base_phases]

            tls_nodes = plans_root.findall(f'./tlLogic[@id="{jid}"]')
            prog_ids = [el.attrib["programID"] for el in tls_nodes]
            self.assertEqual(set(prog_ids), expected_all, f"{jid} eksik/fazla plan: {prog_ids}")
            # SUMO t=0'da en son tanimi aktif yapar -> PLAN_FIXED en sonda olmali
            self.assertEqual(prog_ids[-1], "PLAN_FIXED", f"{jid} icin PLAN_FIXED en sonda olmali")

            for el in tls_nodes:
                pid = el.attrib["programID"]
                phases = el.findall("phase")
                self.assertEqual(
                    len(phases),
                    len(base_phases),
                    f"{jid}/{pid} faz sayisi eslesmiyor",
                )
                for idx, (ph, b_state, b_dur) in enumerate(zip(phases, base_states, base_durs)):
                    st = ph.attrib["state"]
                    dur = float(ph.attrib["duration"])
                    self.assertEqual(st, b_state, f"{jid}/{pid} faz {idx} state uyusmuyor")
                    self.assertGreater(dur, 0.0)
                    # Sari (y) veya tum-kirmizi (r) guvenlik fazlarinin suresi birebir korunmali
                    if "y" in st or set(st) == {"r"}:
                        self.assertEqual(
                            dur,
                            b_dur,
                            f"{jid}/{pid} guvenlik fazi {idx} suresi degismis: {dur} != {b_dur}",
                        )
                    if pid == "PLAN_FIXED":
                        self.assertEqual(dur, b_dur, f"{jid}/PLAN_FIXED faz {idx} baz sureyle ayni olmali")

    def test_2_default_plan_at_t0_is_plan_fixed(self) -> None:
        sumocfg = SCENARIOS_DIR / "S1_seed42.sumocfg"
        traci.start([SUMO_BIN, "-c", str(sumocfg), "--no-warnings", "true"])
        try:
            for jid in JUNCTIONS:
                self.assertEqual(traci.trafficlight.getProgram(jid), "PLAN_FIXED")
        finally:
            traci.close(False)

    def test_3_live_traci_set_program_transitions(self) -> None:
        # Hem S2 hem S3 uzerinde yesil ve sari faz anlarinda plan gecisi testi
        switch_steps = [15, 42, 70, 96, 130, 175, 220, 260, 310, 355]
        for scenario in ("S2", "S3"):
            sumocfg = SCENARIOS_DIR / f"{scenario}_seed42.sumocfg"
            traci.start([SUMO_BIN, "-c", str(sumocfg), "--no-warnings", "true"])
            collisions = 0
            teleports = 0
            try:
                switch_idx = 0
                for step in range(1, 380):
                    traci.simulationStep()
                    collisions += int(traci.simulation.getCollidingVehiclesNumber())
                    teleports += int(traci.simulation.getStartingTeleportNumber())
                    if switch_idx < len(switch_steps) and step == switch_steps[switch_idx]:
                        target_plan = TRANSITION_SEQUENCE[switch_idx % len(TRANSITION_SEQUENCE)]
                        for jid in JUNCTIONS:
                            traci.trafficlight.setProgram(jid, target_plan)
                            self.assertEqual(traci.trafficlight.getProgram(jid), target_plan)
                            p_idx = int(traci.trafficlight.getPhase(jid))
                            self.assertIn(p_idx, (0, 1, 2, 3))
                        switch_idx += 1
            finally:
                traci.close(False)
            self.assertEqual(collisions, 0, f"{scenario} plan gecisinde carpisma olustu")
            self.assertEqual(teleports, 0, f"{scenario} plan gecisinde teleport olustu")

    def test_4_s3_disruption_coexists_with_tls_plans(self) -> None:
        sumocfg = SCENARIOS_DIR / "S3_seed42.sumocfg"
        traci.start([SUMO_BIN, "-c", str(sumocfg), "--no-warnings", "true"])
        try:
            # t=0'da PLAN_FIXED aktif ve 187029079#4_0 acik
            self.assertEqual(traci.trafficlight.getProgram("K2"), "PLAN_FIXED")
            for _ in range(295):
                traci.simulationStep()
            disallowed_before = set(traci.lane.getDisallowed("187029079#4_0"))
            self.assertNotIn("passenger", disallowed_before)

            # t=305'te S3_disruption.add.xml serit kapanmasi aktif olmali
            for _ in range(10):
                traci.simulationStep()
            disallowed_after = set(traci.lane.getDisallowed("187029079#4_0"))
            self.assertIn("passenger", disallowed_after)
        finally:
            traci.close(False)

    def test_5_directional_effectiveness_s2_and_s3(self) -> None:
        s2_fixed_m, _, s2_f_col, s2_f_tel = _measure_avg_approach_queues("S2", 42, "PLAN_FIXED")
        s2_main_m, _, s2_m_col, s2_m_tel = _measure_avg_approach_queues("S2", 42, "PLAN_HIGH_MAIN")
        self.assertEqual(s2_f_col + s2_m_col, 0)
        self.assertEqual(s2_f_tel + s2_m_tel, 0)
        self.assertLess(
            s2_main_m,
            s2_fixed_m,
            f"S2'de PLAN_HIGH_MAIN ana kuyrugu azaltmali: {s2_main_m} < {s2_fixed_m}",
        )

        _, s3_fixed_s, s3_f_col, s3_f_tel = _measure_avg_approach_queues("S3", 42, "PLAN_FIXED")
        _, s3_side_s, s3_s_col, s3_s_tel = _measure_avg_approach_queues("S3", 42, "PLAN_HIGH_SIDE")
        self.assertEqual(s3_f_col + s3_s_col, 0)
        self.assertEqual(s3_f_tel + s3_s_tel, 0)
        self.assertLess(
            s3_side_s,
            s3_fixed_s,
            f"S3'te PLAN_HIGH_SIDE yan yol kuyrugunu azaltmali: {s3_side_s} < {s3_fixed_s}",
        )


if __name__ == "__main__":
    unittest.main()
