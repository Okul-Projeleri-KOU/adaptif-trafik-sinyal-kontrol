#!/usr/bin/env python3
"""
S1, S2, S3 trafik senaryolari ve 3 seed (42, 100, 2026) icin
deterministik SUMO rota (.rou.xml) ve yapilandirma (.sumocfg) uretici.
"""

from __future__ import annotations

import math
import random
import xml.etree.ElementTree as ET
from pathlib import Path

import sumolib

SCENARIOS_DIR = Path(__file__).resolve().parent
NETWORK_FILE = SCENARIOS_DIR.parent / "network" / "corridor.net.xml"

SIM_DURATION_S = 1200
SEEDS = [42, 100, 2026]

# Ana arter ve yan yol rota kontrol noktalari (Alanya 25 Metrelik Yol koridoru)
ROUTE_WAYPOINTS: dict[str, list[str]] = {
    "main_WE_full": ["73067810#4", "73067810#7", "72037277#7", "72037277#12", "187029080#5"],
    "main_EW_full": ["85664811#6", "904454958#0", "187029079#4", "187029079#16", "72037281#1"],
    "side_K1_to_south": ["1575184032#6", "1575184032#10", "378952760#1"],
    "side_K1_to_east": ["1575184032#6", "1575184032#10", "72037277#7", "72037277#12", "187029080#5"],
    "side_K2_to_west": ["71906036#5", "71906036#9", "187029079#16", "72037281#1"],
    "side_K2_to_east": ["71906036#5", "71906036#9", "72037277#12", "187029080#5"],
    "side_K3_to_east": ["37136413#4", "37136413#9", "187029080#5"],
    "side_K3_to_west": ["37136413#4", "37136413#9", "187029079#4", "187029079#16", "72037281#1"],
}

# Arac tipi dagilimi (toplam 1.0)
VEHICLE_TYPES = [
    ("car", 0.88),
    ("van", 0.08),
    ("bus", 0.04),
]

# Senaryo bazli zaman araligi akis oranlari (arac/saat)
# Her eleman: (baslangic_sn, bitis_sn, {rota_id: arac_saat})
SCENARIO_PROFILES: dict[str, list[tuple[int, int, dict[str, float]]]] = {
    # S1: Normal / baz trafik - dengeli, akici, LOW / alt-MEDIUM bandinda
    "S1": [
        (
            0,
            1200,
            {
                "main_WE_full": 150,
                "main_EW_full": 165,
                "side_K1_to_south": 65,
                "side_K1_to_east": 35,
                "side_K2_to_west": 60,
                "side_K2_to_east": 45,
                "side_K3_to_east": 55,
                "side_K3_to_west": 30,
            },
        ),
    ],
    # S2: Ana yon talep artisi (250-850 sn araliginda ana koridorda zirve talep)
    "S2": [
        (
            0,
            250,
            {
                "main_WE_full": 180,
                "main_EW_full": 200,
                "side_K1_to_south": 70,
                "side_K1_to_east": 40,
                "side_K2_to_west": 65,
                "side_K2_to_east": 45,
                "side_K3_to_east": 55,
                "side_K3_to_west": 35,
            },
        ),
        (
            250,
            850,
            {
                "main_WE_full": 720,
                "main_EW_full": 780,
                "side_K1_to_south": 90,
                "side_K1_to_east": 50,
                "side_K2_to_west": 80,
                "side_K2_to_east": 55,
                "side_K3_to_east": 65,
                "side_K3_to_west": 40,
            },
        ),
        (
            850,
            1200,
            {
                "main_WE_full": 170,
                "main_EW_full": 185,
                "side_K1_to_south": 70,
                "side_K1_to_east": 40,
                "side_K2_to_west": 65,
                "side_K2_to_east": 45,
                "side_K3_to_east": 55,
                "side_K3_to_west": 35,
            },
        ),
    ],
    # S3: Bozulma senaryosu - 250-850 sn yan yollardan yogun katilim + 300-800 sn K2 serit kapanmasi
    "S3": [
        (
            0,
            250,
            {
                "main_WE_full": 170,
                "main_EW_full": 190,
                "side_K1_to_south": 80,
                "side_K1_to_east": 45,
                "side_K2_to_west": 75,
                "side_K2_to_east": 55,
                "side_K3_to_east": 65,
                "side_K3_to_west": 40,
            },
        ),
        (
            250,
            850,
            {
                "main_WE_full": 210,
                "main_EW_full": 270,
                "side_K1_to_south": 460,
                "side_K1_to_east": 240,
                "side_K2_to_west": 420,
                "side_K2_to_east": 280,
                "side_K3_to_east": 260,
                "side_K3_to_west": 160,
            },
        ),
        (
            850,
            1200,
            {
                "main_WE_full": 160,
                "main_EW_full": 180,
                "side_K1_to_south": 70,
                "side_K1_to_east": 40,
                "side_K2_to_west": 65,
                "side_K2_to_east": 45,
                "side_K3_to_east": 55,
                "side_K3_to_west": 35,
            },
        ),
    ],
}


def resolve_routes(net: sumolib.net.Net) -> dict[str, list[str]]:
    resolved: dict[str, list[str]] = {}
    for route_id, waypoints in ROUTE_WAYPOINTS.items():
        edges: list[str] = []
        for idx in range(len(waypoints) - 1):
            e1 = net.getEdge(waypoints[idx])
            e2 = net.getEdge(waypoints[idx + 1])
            path, _ = net.getShortestPath(e1, e2)
            if not path:
                raise RuntimeError(f"Rota bulunamadi: {route_id} ({waypoints[idx]} -> {waypoints[idx + 1]})")
            edge_ids = [e.getID() for e in path]
            if edges:
                edges.extend(edge_ids[1:])
            else:
                edges.extend(edge_ids)
        resolved[route_id] = edges
    return resolved


def pick_vtype(rng: random.Random) -> str:
    r = rng.random()
    acc = 0.0
    for vtype, prob in VEHICLE_TYPES:
        acc += prob
        if r <= acc:
            return vtype
    return VEHICLE_TYPES[0][0]


def generate_vehicles(scenario: str, seed: int) -> list[tuple[float, str, str]]:
    """Belirli senaryo ve seed icin (depart_s, route_id, vtype) listesi uretir."""
    rng = random.Random(seed * 1009 + sum(ord(c) for c in scenario))
    events: list[tuple[float, str, str]] = []

    for start_s, end_s, route_rates in SCENARIO_PROFILES[scenario]:
        for route_id, veh_per_hour in route_rates.items():
            if veh_per_hour <= 0:
                continue
            rate_per_sec = veh_per_hour / 3600.0
            t = float(start_s)
            while True:
                # Poisson sureci: ustel aralikli kalkis zamani
                u = max(rng.random(), 1e-12)
                dt = -math.log(u) / rate_per_sec
                t += dt
                if t >= end_s:
                    break
                events.append((round(t, 2), route_id, pick_vtype(rng)))

    events.sort(key=lambda item: (item[0], item[1]))
    return events


def write_rou_file(path: Path, routes: dict[str, list[str]], vehicles: list[tuple[float, str, str]], scenario: str, seed: int) -> None:
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        f'<!-- Otomatik uretildi: {scenario}, seed={seed}, sure={SIM_DURATION_S}s -->',
        '<routes xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" '
        'xsi:noNamespaceSchemaLocation="http://sumo.dlr.de/xsd/routes_file.xsd">',
        '    <vType id="car" accel="2.6" decel="4.5" sigma="0.5" length="4.5" minGap="2.5" maxSpeed="16.67" guiShape="passenger"/>',
        '    <vType id="van" accel="2.0" decel="4.0" sigma="0.5" length="6.0" minGap="2.8" maxSpeed="13.89" guiShape="delivery"/>',
        '    <vType id="bus" accel="1.4" decel="3.5" sigma="0.5" length="11.0" minGap="3.0" maxSpeed="12.50" guiShape="bus"/>',
        "",
    ]

    for route_id, edge_list in routes.items():
        lines.append(f'    <route id="{route_id}" edges="{" ".join(edge_list)}"/>')
    lines.append("")

    for idx, (depart, route_id, vtype) in enumerate(vehicles):
        veh_id = f"{scenario}_s{seed}_{idx:04d}"
        lines.append(
            f'    <vehicle id="{veh_id}" type="{vtype}" route="{route_id}" '
            f'depart="{depart:.2f}" departLane="best" departSpeed="max"/>'
        )

    lines.append("</routes>")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_sumocfg(path: Path, scenario: str, seed: int) -> None:
    if scenario == "S3":
        add_files = "../network/tls_plans.add.xml,S3_disruption.add.xml"
    else:
        add_files = "../network/tls_plans.add.xml"
    add_line = f'        <additional-files value="{add_files}"/>\n'

    content = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        f'<!-- {scenario} senaryosu (seed={seed}) SUMO yapilandirmasi -->\n'
        '<configuration xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" '
        'xsi:noNamespaceSchemaLocation="http://sumo.dlr.de/xsd/sumoConfiguration.xsd">\n'
        '    <input>\n'
        '        <net-file value="../network/corridor.net.xml"/>\n'
        f'        <route-files value="{scenario}_seed{seed}.rou.xml"/>\n'
        f'{add_line}'
        '    </input>\n'
        '    <time>\n'
        '        <begin value="0"/>\n'
        f'        <end value="{SIM_DURATION_S}"/>\n'
        '        <step-length value="1.0"/>\n'
        '    </time>\n'
        '    <processing>\n'
        '        <ignore-route-errors value="false"/>\n'
        '    </processing>\n'
        '    <random_number>\n'
        f'        <seed value="{seed}"/>\n'
        '    </random_number>\n'
        '    <report>\n'
        '        <no-step-log value="true"/>\n'
        '    </report>\n'
        '</configuration>\n'
    )
    path.write_text(content, encoding="utf-8")


def main() -> None:
    net = sumolib.net.readNet(str(NETWORK_FILE))
    routes = resolve_routes(net)

    for scenario in ("S1", "S2", "S3"):
        for seed in SEEDS:
            vehicles = generate_vehicles(scenario, seed)
            rou_path = SCENARIOS_DIR / f"{scenario}_seed{seed}.rou.xml"
            cfg_path = SCENARIOS_DIR / f"{scenario}_seed{seed}.sumocfg"
            write_rou_file(rou_path, routes, vehicles, scenario, seed)
            write_sumocfg(cfg_path, scenario, seed)
            print(f"[OK] {rou_path.name} ({len(vehicles)} arac) & {cfg_path.name}")


if __name__ == "__main__":
    main()
