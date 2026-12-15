"""Sahte trafik verisi uretir (SUMO hazir olmadan Spark ve sink'i denemek icin).

traffic.raw.junction sozlesmesine uyar. --decisions ile ayrica
traffic.control.decisions mesaji da uretir (decision_sink testi icin).
"""
import argparse
import json
import os
import random
import time

import yaml
from confluent_kafka import Producer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPICS_FILE = os.getenv("TOPICS_FILE", "/opt/configs/topics.yaml")

# kavsak -> (serit, kol)
LANES = {
    "K1": [("K1_N_0", "main"), ("K1_S_0", "main"), ("K1_E_0", "side"), ("K1_W_0", "side")],
    "K2": [("K2_N_0", "main"), ("K2_S_0", "main"), ("K2_E_0", "side"), ("K2_W_0", "side")],
    "K3": [("K3_N_0", "main"), ("K3_S_0", "main"), ("K3_E_0", "side"), ("K3_W_0", "side")],
}


def now_ms():
    return int(time.time() * 1000)


def lane_state(sim_t, approach, rng):
    """S2 benzeri: 250-850 sn arasi ana koldaki kuyruk artar."""
    peak = 250 <= sim_t <= 850
    base = 2.0
    if approach == "main" and peak:
        base = 2.0 + 14.0 * min(1.0, (sim_t - 250) / 150)
    queue = max(0, int(rng.gauss(base, 1.2)))
    occ = min(100.0, queue * 4.5 + rng.uniform(2, 8))
    speed = max(0.3, 11.0 - queue * 0.6 + rng.uniform(-0.5, 0.5))
    wait = queue * 2.7 + rng.uniform(0, 4)
    return queue, round(wait, 1), round(speed, 2), round(occ, 1), queue + rng.randint(1, 4)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default="MOCK_S2_adaptive_seed42")
    ap.add_argument("--scenario", default="S2")
    ap.add_argument("--control-mode", default="adaptive")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--duration", type=int, default=1200, help="sim saniyesi")
    ap.add_argument("--delay-ms", type=int, default=100, help="sim saniyesi basina bekleme")
    ap.add_argument("--decisions", action="store_true",
                    help="40 sim sn'de bir sahte karar mesaji da uret")
    args = ap.parse_args()

    with open(TOPICS_FILE, encoding="utf-8") as f:
        topics = yaml.safe_load(f)["topics"]
    rng = random.Random(args.seed)
    prod = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
    plan = {j: "PLAN_LOW" for j in LANES}

    base = {"run_id": args.run_id, "scenario": args.scenario,
            "control_mode": args.control_mode, "seed": args.seed}

    for t in range(1, args.duration + 1):
        for junction, lanes in LANES.items():
            for lane_id, approach in lanes:
                q, wait, speed, occ, count = lane_state(t, approach, rng)
                msg = {**base, "sim_time": float(t), "event_ts_ms": now_ms(),
                       "junction_id": junction, "lane_id": lane_id, "approach": approach,
                       "queue_length": q, "waiting_time_s": wait, "mean_speed_mps": speed,
                       "occupancy_pct": occ, "vehicle_count": count,
                       "active_plan": plan[junction]}
                prod.produce(topics["raw_junction"], key=junction,
                             value=json.dumps(msg))

            if args.decisions and t % 40 == 0:
                new_plan = rng.choice(["PLAN_LOW", "PLAN_MEDIUM", "PLAN_HIGH_MAIN"])
                ev = now_ms()
                spark_ts, dec_ts, app_ts = ev + 300, ev + 350, ev + 520
                dec = {**base, "junction_id": junction, "applied_sim_time": float(t),
                       "density_level": {"PLAN_LOW": "LOW", "PLAN_MEDIUM": "MEDIUM"}.get(new_plan, "HIGH"),
                       "prev_plan": plan[junction], "new_plan": new_plan,
                       "reason": "mock", "max_event_ts_ms": ev, "spark_ts_ms": spark_ts,
                       "decision_ts_ms": dec_ts, "applied_ts_ms": app_ts,
                       "e2e_latency_ms": app_ts - ev}
                prod.produce(topics["control_decisions"], key=junction,
                             value=json.dumps(dec))
                plan[junction] = new_plan

        prod.poll(0)
        if t % 50 == 0:
            print(f"sim_time={t}/{args.duration}", flush=True)
        time.sleep(args.delay_ms / 1000)

    prod.flush()
    print("bitti", flush=True)


if __name__ == "__main__":
    main()
