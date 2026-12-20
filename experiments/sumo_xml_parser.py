#!/usr/bin/env python3
"""SUMO XML ciktilarini (tripinfo, summary, queue) deney metriklerine ayristirir.

Plan Bolum 7 metrikleri ve ClickHouse traffic.experiment_summary tablosuyla birebir uyumludur:
  - avg_waiting_s      : tripinfo waitingTime ortalamasi (sn)
  - avg_queue          : izlenen K1-K3 giris seritlerinden kavsak basina ort. kuyruk (arac, 7.0 m/arac)
  - max_queue          : izlenen K1-K3 giris seritlerinden kavsak basina maks. kuyruk (arac)
  - avg_travel_time_s  : tripinfo duration ortalamasi (sn)
  - throughput_veh_h   : tamamlanan arac * (3600 / sim_duration_s)
  - avg_speed_mps      : tripinfo (routeLength / duration) ortalamasi (m/sn)
  - avg_stops          : tripinfo waitingCount ortalamasi
  - completed_vehicles : tamamlanan arac sayisi (tripinfo kayit adedi)
"""

from __future__ import annotations

import argparse
import json
import sys
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_LANE_MAP = PROJECT_ROOT / "sumo" / "network" / "lane_map.json"
DEFAULT_VEHICLE_LENGTH_M = 7.0  # car length (4.5 m) + minGap (2.5 m)

CLICKHOUSE_SUMMARY_COLUMNS: tuple[str, ...] = (
    "run_id",
    "scenario",
    "control_mode",
    "seed",
    "avg_waiting_s",
    "avg_queue",
    "max_queue",
    "avg_travel_time_s",
    "throughput_veh_h",
    "avg_speed_mps",
    "avg_stops",
    "completed_vehicles",
)


def load_lane_lookup(lane_map_path: Path = DEFAULT_LANE_MAP) -> tuple[dict[str, tuple[str, str]], list[str]]:
    """lane_map.json'dan {lane_id: (junction_id, approach)} sozlugu ve kavsak listesini dondurur."""
    with lane_map_path.open("r", encoding="utf-8") as fh:
        data = json.load(fh)

    lookup: dict[str, tuple[str, str]] = {}
    junctions: list[str] = []
    for jid, jinfo in data.get("junctions", {}).items():
        junctions.append(jid)
        for lane in jinfo.get("lanes", []):
            lookup[str(lane["lane_id"])] = (jid, str(lane["approach"]))
    return lookup, sorted(junctions)


def parse_tripinfo(tripinfo_path: Path, sim_duration_s: float = 1200.0) -> dict[str, Any]:
    """--tripinfo-output XML dosyasindan tamamlanan arac bazli trafik metriklerini hesaplar."""
    if not tripinfo_path.exists():
        raise FileNotFoundError(f"tripinfo XML bulunamadi: {tripinfo_path}")

    count = 0
    waiting_sum = 0.0
    duration_sum = 0.0
    stops_sum = 0.0
    speed_sum = 0.0
    speed_count = 0

    for _event, elem in ET.iterparse(tripinfo_path, events=("end",)):
        if elem.tag != "tripinfo":
            continue
        count += 1
        waiting_sum += float(elem.attrib.get("waitingTime", "0") or 0.0)
        duration = float(elem.attrib.get("duration", "0") or 0.0)
        route_len = float(elem.attrib.get("routeLength", "0") or 0.0)
        duration_sum += duration
        stops_sum += float(elem.attrib.get("waitingCount", "0") or 0.0)
        if duration > 0.0:
            speed_sum += route_len / duration
            speed_count += 1
        elem.clear()

    if count == 0:
        return {
            "completed_vehicles": 0,
            "avg_waiting_s": 0.0,
            "avg_travel_time_s": 0.0,
            "throughput_veh_h": 0.0,
            "avg_speed_mps": 0.0,
            "avg_stops": 0.0,
        }

    scale_h = 3600.0 / max(float(sim_duration_s), 1.0)
    return {
        "completed_vehicles": count,
        "avg_waiting_s": round(waiting_sum / count, 3),
        "avg_travel_time_s": round(duration_sum / count, 3),
        "throughput_veh_h": round(count * scale_h, 2),
        "avg_speed_mps": round(speed_sum / speed_count, 3) if speed_count else 0.0,
        "avg_stops": round(stops_sum / count, 3),
    }


def parse_queue(
    queue_path: Path,
    lane_lookup: dict[str, tuple[str, str]],
    junctions: list[str],
    sim_duration_s: float = 1200.0,
    veh_length_m: float = DEFAULT_VEHICLE_LENGTH_M,
) -> dict[str, Any]:
    """--queue-output XML dosyasindan izlenen K1-K3 seritleri icin kuyruk metriklerini hesaplar.

    Her sim adiminda her kavsak icin izlenen seritlerdeki queueing_length (m) toplanir ve
    veh_length_m (7.0 m) ile bolunerek arac sayisina cevrilir.
    """
    if not queue_path.exists():
        raise FileNotFoundError(f"queue XML bulunamadi: {queue_path}")

    j_count = max(len(junctions), 1)
    step_count = 0
    total_queue_m_sum = 0.0
    main_queue_m_sum = 0.0
    side_queue_m_sum = 0.0
    max_junction_queue_m = 0.0

    for _event, elem in ET.iterparse(queue_path, events=("end",)):
        if elem.tag != "data":
            continue
        step_count += 1
        step_j_total: dict[str, float] = {j: 0.0 for j in junctions}
        step_main = 0.0
        step_side = 0.0

        lanes_node = elem.find("lanes")
        if lanes_node is not None:
            for lane_el in lanes_node.findall("lane"):
                lane_id = lane_el.attrib.get("id", "")
                info = lane_lookup.get(lane_id)
                if info is None:
                    continue
                q_len_m = float(lane_el.attrib.get("queueing_length", "0") or 0.0)
                if q_len_m <= 0.0:
                    continue
                jid, approach = info
                step_j_total[jid] = step_j_total.get(jid, 0.0) + q_len_m
                if approach == "main":
                    step_main += q_len_m
                else:
                    step_side += q_len_m

        for q_m in step_j_total.values():
            total_queue_m_sum += q_m
            if q_m > max_junction_queue_m:
                max_junction_queue_m = q_m
        main_queue_m_sum += step_main
        side_queue_m_sum += step_side
        elem.clear()

    denom_steps = step_count if step_count > 0 else max(int(round(sim_duration_s)), 1)
    denom = denom_steps * j_count
    avg_q_m = total_queue_m_sum / denom
    avg_main_m = main_queue_m_sum / denom
    avg_side_m = side_queue_m_sum / denom
    vlen = max(float(veh_length_m), 1e-6)

    return {
        "queue_steps": step_count,
        "avg_queue": round(avg_q_m / vlen, 3),
        "max_queue": round(max_junction_queue_m / vlen, 3),
        "avg_queue_m": round(avg_q_m, 2),
        "max_queue_m": round(max_junction_queue_m, 2),
        "avg_main_queue": round(avg_main_m / vlen, 3),
        "avg_side_queue": round(avg_side_m / vlen, 3),
    }


def parse_summary(summary_path: Path) -> dict[str, Any]:
    """--summary-output XML dosyasindan son adim tanilama degerlerini okur."""
    if not summary_path.exists():
        raise FileNotFoundError(f"summary XML bulunamadi: {summary_path}")

    last_attrib: dict[str, str] | None = None
    for _event, elem in ET.iterparse(summary_path, events=("end",)):
        if elem.tag == "step":
            last_attrib = dict(elem.attrib)
            elem.clear()

    if not last_attrib:
        return {
            "loaded_vehicles": 0,
            "running_at_end": 0,
            "ended_vehicles": 0,
            "teleports": 0,
            "collisions": 0,
        }

    return {
        "loaded_vehicles": int(float(last_attrib.get("loaded", "0") or 0)),
        "running_at_end": int(float(last_attrib.get("running", "0") or 0)),
        "ended_vehicles": int(float(last_attrib.get("ended", "0") or 0)),
        "teleports": int(float(last_attrib.get("teleports", "0") or 0)),
        "collisions": int(float(last_attrib.get("collisions", "0") or 0)),
    }


def parse_run_outputs(
    outputs_dir: Path,
    run_id: str,
    scenario: str,
    control_mode: str,
    seed: int,
    sim_duration_s: float = 1200.0,
    lane_map_path: Path = DEFAULT_LANE_MAP,
    veh_length_m: float = DEFAULT_VEHICLE_LENGTH_M,
) -> dict[str, Any]:
    """Tek bir kosuma ait tripinfo, queue ve summary XML ciktilarini birlestirir."""
    prefix = outputs_dir / run_id
    lane_lookup, junctions = load_lane_lookup(lane_map_path)

    trip = parse_tripinfo(Path(f"{prefix}.tripinfo.xml"), sim_duration_s=sim_duration_s)
    queue = parse_queue(
        Path(f"{prefix}.queue.xml"),
        lane_lookup=lane_lookup,
        junctions=junctions,
        sim_duration_s=sim_duration_s,
        veh_length_m=veh_length_m,
    )
    summary = parse_summary(Path(f"{prefix}.summary.xml"))

    return {
        "run_id": run_id,
        "scenario": scenario,
        "control_mode": control_mode,
        "seed": int(seed),
        "avg_waiting_s": trip["avg_waiting_s"],
        "avg_queue": queue["avg_queue"],
        "max_queue": queue["max_queue"],
        "avg_travel_time_s": trip["avg_travel_time_s"],
        "throughput_veh_h": trip["throughput_veh_h"],
        "avg_speed_mps": trip["avg_speed_mps"],
        "avg_stops": trip["avg_stops"],
        "completed_vehicles": trip["completed_vehicles"],
        "avg_queue_m": queue["avg_queue_m"],
        "max_queue_m": queue["max_queue_m"],
        "avg_main_queue": queue["avg_main_queue"],
        "avg_side_queue": queue["avg_side_queue"],
        "teleports": summary["teleports"],
        "collisions": summary["collisions"],
        "loaded_vehicles": summary["loaded_vehicles"],
        "running_at_end": summary["running_at_end"],
    }


def to_clickhouse_row(record: dict[str, Any]) -> dict[str, Any]:
    """Birlesik kayittan yalnizca ClickHouse experiment_summary kolonlarini suzer."""
    return {col: record[col] for col in CLICKHOUSE_SUMMARY_COLUMNS}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="SUMO tripinfo/summary/queue XML ayristirici")
    ap.add_argument("--outputs-dir", type=Path, default=PROJECT_ROOT / "sumo" / "outputs")
    ap.add_argument("--run-id", required=True, help="XML dosya oneki (orn. S2_adaptive_seed42)")
    ap.add_argument("--scenario", default="S2", choices=["S1", "S2", "S3"])
    ap.add_argument("--mode", default="adaptive", choices=["fixed", "adaptive"])
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--sim-duration", type=float, default=1200.0)
    ap.add_argument("--lane-map", type=Path, default=DEFAULT_LANE_MAP)
    args = ap.parse_args(argv)

    result = parse_run_outputs(
        outputs_dir=args.outputs_dir,
        run_id=args.run_id,
        scenario=args.scenario,
        control_mode=args.mode,
        seed=args.seed,
        sim_duration_s=args.sim_duration,
        lane_map_path=args.lane_map,
    )
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
