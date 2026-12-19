#!/usr/bin/env python3
"""
SUMO TraCI -> Kafka Producer (traffic.raw.junction).

Secilen senaryoyu (S1/S2/S3) ve tohumu (42/100/2026) TraCI uzerinden
adim adim calistirir, K1-K3 kavsaklarindaki 13 giris seridinden metrikleri
toplayip configs/schemas.json sozlesmesine uygun JSON olarak Kafka'ya basar.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

import traci
import yaml
from dotenv import load_dotenv

try:
    from confluent_kafka import Producer as ConfluentProducer
except ImportError:  # pragma: no cover
    ConfluentProducer = None  # type: ignore[assignment]

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from producer.command_applier import (  # noqa: E402
    KafkaCommandConsumer,
    TraciCommandApplier,
    load_control_config,
    resolve_config_dir,
)
from producer.schema_validator import load_schemas, validate_record  # noqa: E402

LOGGER = logging.getLogger("traffic_producer")

DEFAULT_LANE_MAP = PROJECT_ROOT / "sumo" / "network" / "lane_map.json"
DEFAULT_TOPICS_FILE = PROJECT_ROOT / "configs" / "topics.yaml"
DEFAULT_SCHEMAS_FILE = PROJECT_ROOT / "configs" / "schemas.json"
DEFAULT_SCENARIOS_DIR = PROJECT_ROOT / "sumo" / "scenarios"
DEFAULT_OUTPUTS_DIR = PROJECT_ROOT / "sumo" / "outputs"


@dataclass(frozen=True)
class LaneInfo:
    junction_id: str
    tls_id: str
    lane_id: str
    edge_id: str
    approach: str
    street: str


class MessageSink(Protocol):
    """Kafka veya dry-run/mock cikti arayuzu."""

    def send(self, topic: str, key: str, record: dict[str, Any]) -> None: ...

    def flush(self) -> None: ...


class KafkaMessageSink:
    """confluent-kafka uzerinden gercek Kafka broker'a yayin yapar."""

    def __init__(self, bootstrap_servers: str) -> None:
        if ConfluentProducer is None:
            raise RuntimeError("confluent-kafka kurulu degil. 'pip install confluent-kafka' calistirin.")
        self._bootstrap = bootstrap_servers
        self._delivered = 0
        self._errors = 0
        self._producer = ConfluentProducer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": "traffic-traci-producer",
                "acks": "all",
                "linger.ms": 5,
            }
        )

    def _on_delivery(self, err: Any, _msg: Any) -> None:
        if err is not None:
            self._errors += 1
            LOGGER.error("Kafka teslimat hatasi: %s", err)
        else:
            self._delivered += 1

    def send(self, topic: str, key: str, record: dict[str, Any]) -> None:
        payload = json.dumps(record, ensure_ascii=False).encode("utf-8")
        self._producer.produce(
            topic=topic,
            key=key.encode("utf-8"),
            value=payload,
            callback=self._on_delivery,
        )
        self._producer.poll(0)

    def flush(self) -> None:
        remaining = self._producer.flush(10.0)
        if remaining > 0:
            LOGGER.warning("Kafka flush sonrasi teslim edilemeyen mesaj sayisi: %d", remaining)
        if self._errors > 0:
            raise RuntimeError(f"Kafka yayininda {self._errors} teslimat hatasi olustu.")

    @property
    def delivered_count(self) -> int:
        return self._delivered


class DryRunMessageSink:
    """Kafka'ya baglanmadan mesajlari dogrular ve ornek kayitlari toplar."""

    def __init__(self, topic_schema: dict[str, Any], sample_limit: int = 2) -> None:
        self._schema = topic_schema
        self._sample_limit = sample_limit
        self.total_count = 0
        self.error_count = 0
        self.samples: list[dict[str, Any]] = []
        self.junctions_seen: set[str] = set()
        self.lanes_seen: set[str] = set()
        self.approaches_seen: set[str] = set()

    def send(self, topic: str, key: str, record: dict[str, Any]) -> None:
        if key != record.get("junction_id"):
            self.error_count += 1
            raise ValueError(f"Kafka key uyusmazligi: key={key!r}, junction_id={record.get('junction_id')!r}")

        errors = validate_record(record, self._schema)
        if errors:
            self.error_count += len(errors)
            raise ValueError(f"Sema dogrulama hatasi ({topic}): {'; '.join(errors)}")

        self.total_count += 1
        self.junctions_seen.add(record["junction_id"])
        self.lanes_seen.add(record["lane_id"])
        self.approaches_seen.add(record["approach"])

        # Bos olmayan (arac iceren) ornek mesajlari oncelikle sakla
        if len(self.samples) < self._sample_limit:
            if record["vehicle_count"] > 0 or record["sim_time"] >= 30.0:
                self.samples.append(dict(record))

    def flush(self) -> None:
        pass


def load_lane_map(path: Path = DEFAULT_LANE_MAP) -> list[LaneInfo]:
    with path.open("r", encoding="utf-8") as fh:
        data = json.load(fh)
    lanes: list[LaneInfo] = []
    for jid, jinfo in data["junctions"].items():
        tls_id = jinfo.get("tls_id", jid)
        for item in jinfo["lanes"]:
            lanes.append(
                LaneInfo(
                    junction_id=jid,
                    tls_id=tls_id,
                    lane_id=item["lane_id"],
                    edge_id=item["edge_id"],
                    approach=item["approach"],
                    street=item.get("street", ""),
                )
            )
    return lanes


def load_raw_topic_name(path: Path = DEFAULT_TOPICS_FILE) -> str:
    with path.open("r", encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)
    return str(cfg["topics"]["raw_junction"])


def resolve_sumo_binary(cli_binary: str | None = None) -> str:
    """SUMO calistirilabilir yolunu CLI > ENV (SUMO_BINARY) > fallback sirasiyla cozer."""
    if cli_binary and cli_binary.strip():
        return cli_binary.strip()

    env_binary = os.getenv("SUMO_BINARY", "").strip()
    if env_binary:
        if "/" in env_binary or "\\" in env_binary:
            return env_binary
        venv_candidate = PROJECT_ROOT / ".venv" / "bin" / env_binary
        if venv_candidate.exists():
            return str(venv_candidate)
        return env_binary

    venv_sumo = PROJECT_ROOT / ".venv" / "bin" / "sumo"
    if venv_sumo.exists():
        return str(venv_sumo)
    return "sumo"


def resolve_step_delay(cli_step_delay: float | None, dry_run: bool = False) -> float:
    """Adim gecikmesini saniye cinsinden CLI > ENV (SIM_STEP_DELAY_MS) > 0 sirasiyla cozer.

    dry_run modunda CLI --step-delay acikca verilmediyse testleri yavaslatmamak icin 0.0 doner.
    """
    if cli_step_delay is not None:
        return max(0.0, float(cli_step_delay))
    if dry_run:
        return 0.0
    raw_ms = os.getenv("SIM_STEP_DELAY_MS", "").strip()
    if not raw_ms:
        return 0.0
    return max(0.0, float(raw_ms) / 1000.0)


def resolve_save_sumo_outputs(cli_save: bool | None = None) -> bool:
    """SUMO XML cikti kaydini CLI > ENV (SAVE_SUMO_OUTPUTS) > False sirasiyla cozer."""
    if cli_save is not None:
        return bool(cli_save)
    raw = os.getenv("SAVE_SUMO_OUTPUTS", "").strip().lower()
    if not raw:
        return False
    return raw in ("1", "true", "yes", "on")


def resolve_outputs_dir(cli_outputs_dir: str | None = None) -> Path:
    """SUMO XML cikti dizinini CLI > ENV (SUMO_OUTPUTS_DIR) > sumo/outputs sirasiyla cozer."""
    raw = (cli_outputs_dir or "").strip() or os.getenv("SUMO_OUTPUTS_DIR", "").strip()
    if not raw:
        return DEFAULT_OUTPUTS_DIR
    candidate = Path(raw)
    if candidate.is_absolute():
        return candidate
    return PROJECT_ROOT / candidate


def normalize_plan_name(program_id: str, control_mode: str) -> str:
    """SUMO varsayilan '0' programini sabit zamanli plan adina cevirir."""
    if not program_id or program_id == "0":
        return "PLAN_FIXED" if control_mode == "fixed" else "PLAN_MEDIUM"
    return program_id


class TrafficProducer:
    """SUMO TraCI adim dongusu ve Kafka raw metrik yayincisi."""

    def __init__(
        self,
        scenario: str,
        seed: int,
        control_mode: str,
        run_id: str,
        sink: MessageSink,
        topic: str,
        lanes: list[LaneInfo],
        sumo_binary: str,
        max_steps: int = 1200,
        step_delay: float = 0.0,
        save_sumo_outputs: bool = False,
        scenarios_dir: Path = DEFAULT_SCENARIOS_DIR,
        outputs_dir: Path = DEFAULT_OUTPUTS_DIR,
        command_applier: TraciCommandApplier | None = None,
        sync_mode: bool = False,
        command_wait_ms: int = 2000,
        window_size_sim_s: int = 10,
    ) -> None:
        self.scenario = scenario
        self.seed = seed
        self.control_mode = control_mode
        self.run_id = run_id
        self.sink = sink
        self.topic = topic
        self.lanes = lanes
        self.sumo_binary = sumo_binary
        self.max_steps = max_steps
        self.step_delay = step_delay
        self.save_sumo_outputs = save_sumo_outputs
        self.scenarios_dir = scenarios_dir
        self.outputs_dir = outputs_dir
        self.command_applier = command_applier if control_mode == "adaptive" else None
        self.sync_mode = bool(sync_mode) and (control_mode == "adaptive")
        self.command_wait_ms = max(0, int(command_wait_ms))
        self.window_size_sim_s = max(1, int(window_size_sim_s))
        self._junction_tls: dict[str, str] = {l.junction_id: l.tls_id for l in lanes}

    def _build_sumo_cmd(self) -> list[str]:
        sumocfg = self.scenarios_dir / f"{self.scenario}_seed{self.seed}.sumocfg"
        if not sumocfg.exists():
            raise FileNotFoundError(f"SUMO yapilandirma dosyasi bulunamadi: {sumocfg}")

        cmd = [
            self.sumo_binary,
            "-c",
            str(sumocfg),
            "--no-warnings",
            "true",
        ]
        if self.save_sumo_outputs:
            self.outputs_dir.mkdir(parents=True, exist_ok=True)
            prefix = self.outputs_dir / self.run_id
            cmd.extend(
                [
                    "--tripinfo-output",
                    f"{prefix}.tripinfo.xml",
                    "--summary-output",
                    f"{prefix}.summary.xml",
                    "--queue-output",
                    f"{prefix}.queue.xml",
                ]
            )
        return cmd

    def _read_active_plans(self) -> dict[str, str]:
        plans: dict[str, str] = {}
        for jid, tls_id in self._junction_tls.items():
            raw_prog = str(traci.trafficlight.getProgram(tls_id))
            plans[jid] = normalize_plan_name(raw_prog, self.control_mode)
        return plans

    def collect_step_records(self, sim_time: float) -> list[dict[str, Any]]:
        """Mevcut sim_time adiminda K1-K3'teki 13 giris seridi icin kayit uretir."""
        event_ts_ms = int(time.time() * 1000)
        active_plans = self._read_active_plans()
        records: list[dict[str, Any]] = []

        for lane in self.lanes:
            queue_length = int(traci.lane.getLastStepHaltingNumber(lane.lane_id))
            waiting_time_s = round(float(traci.lane.getWaitingTime(lane.lane_id)), 3)
            mean_speed_mps = round(float(traci.lane.getLastStepMeanSpeed(lane.lane_id)), 3)
            raw_occ = float(traci.lane.getLastStepOccupancy(lane.lane_id))
            # TraCI getLastStepOccupancy [0, 1] oran dondurur -> 0-100 yuzdeye cevir
            occupancy_pct = round(raw_occ * 100.0 if raw_occ <= 1.0 else raw_occ, 2)
            occupancy_pct = max(0.0, min(100.0, occupancy_pct))
            vehicle_count = int(traci.lane.getLastStepVehicleNumber(lane.lane_id))

            records.append(
                {
                    "run_id": self.run_id,
                    "scenario": self.scenario,
                    "control_mode": self.control_mode,
                    "seed": int(self.seed),
                    "sim_time": float(sim_time),
                    "event_ts_ms": event_ts_ms,
                    "junction_id": lane.junction_id,
                    "lane_id": lane.lane_id,
                    "approach": lane.approach,
                    "queue_length": queue_length,
                    "waiting_time_s": waiting_time_s,
                    "mean_speed_mps": mean_speed_mps,
                    "occupancy_pct": occupancy_pct,
                    "vehicle_count": vehicle_count,
                    "active_plan": active_plans[lane.junction_id],
                }
            )
        return records

    def apply_control_hook(self, sim_time: float) -> None:
        """Adaptive modda traffic.control.commands yoklar, TraCI'ye uygular ve decisions yazar.

        SYNC_MODE=true iken her pencere sinirinda (orn. 10, 20, 30... sn) ham verileri
        Kafka'ya flush edip command_wait_ms suresine kadar komut bekler.
        fixed modda hicbir islem yapmaz.
        """
        if self.control_mode != "adaptive" or self.command_applier is None:
            return

        is_window_boundary = (sim_time > 0.0) and (
            int(round(sim_time)) % self.window_size_sim_s == 0
        )

        if self.sync_mode and is_window_boundary:
            self.sink.flush()
            timeout_s = self.command_wait_ms / 1000.0
            applied, _ = self.command_applier.poll_and_apply(
                applied_sim_time=sim_time,
                timeout_s=timeout_s,
                record_wait=True,
            )
            if applied:
                self.sink.flush()
        else:
            self.command_applier.poll_and_apply(
                applied_sim_time=sim_time,
                timeout_s=0.0,
                record_wait=False,
            )

    def run(self) -> dict[str, Any]:
        sumo_cmd = self._build_sumo_cmd()
        LOGGER.info(
            "SUMO baslatiliyor: run_id=%s scenario=%s seed=%d mode=%s max_steps=%d",
            self.run_id,
            self.scenario,
            self.seed,
            self.control_mode,
            self.max_steps,
        )

        steps_executed = 0
        messages_sent = 0
        t0 = time.monotonic()

        traci.start(sumo_cmd)
        try:
            while steps_executed < self.max_steps:
                traci.simulationStep()
                sim_time = float(traci.simulation.getTime())
                steps_executed += 1

                records = self.collect_step_records(sim_time)
                for rec in records:
                    self.sink.send(self.topic, rec["junction_id"], rec)
                    messages_sent += 1

                if self.control_mode == "adaptive":
                    self.apply_control_hook(sim_time)

                if self.step_delay > 0:
                    time.sleep(self.step_delay)
        finally:
            try:
                traci.close(False)
            except Exception as exc:  # pragma: no cover
                LOGGER.warning("traci.close sirasinda uyari: %s", exc)
            if self.command_applier is not None:
                self.command_applier.close()
            self.sink.flush()

        elapsed_s = round(time.monotonic() - t0, 3)
        summary: dict[str, Any] = {
            "run_id": self.run_id,
            "scenario": self.scenario,
            "seed": self.seed,
            "control_mode": self.control_mode,
            "sync_mode": self.sync_mode,
            "steps_executed": steps_executed,
            "messages_sent": messages_sent,
            "elapsed_s": elapsed_s,
        }
        if self.command_applier is not None:
            summary.update(self.command_applier.get_stats())
        LOGGER.info("Tamamlandi: %s", summary)
        return summary


def build_arg_parser() -> argparse.ArgumentParser:
    load_dotenv(PROJECT_ROOT / ".env")
    default_bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")

    parser = argparse.ArgumentParser(
        description="SUMO TraCI + Kafka Producer (traffic.raw.junction)"
    )
    parser.add_argument(
        "--scenario",
        choices=["S1", "S2", "S3"],
        default=os.getenv("SCENARIO", "S2"),
        help="Trafik senaryosu (S1, S2, S3)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        choices=[42, 100, 2026],
        default=int(os.getenv("SEED", "42")),
        help="Rastgele tohum (42, 100, 2026)",
    )
    parser.add_argument(
        "--mode",
        choices=["fixed", "adaptive"],
        default=os.getenv("CONTROL_MODE", "fixed"),
        help="Kontrol modu (varsayilan: CONTROL_MODE veya fixed)",
    )
    parser.add_argument(
        "--run-id",
        default=os.getenv("RUN_ID", ""),
        help="Kosum kimligi (varsayilan: RUN_ID veya otomatik benzersiz uretim)",
    )
    parser.add_argument(
        "--kafka-bootstrap",
        default=default_bootstrap,
        help="Kafka bootstrap adresi (host: localhost:9094, Docker agi: kafka:9092)",
    )
    parser.add_argument(
        "--sumo-binary",
        default=None,
        help="SUMO calistirilabilir yolu (oncelik: CLI > SUMO_BINARY > .venv/bin/sumo > sumo)",
    )
    parser.add_argument(
        "--max-steps",
        type=int,
        default=int(os.getenv("SIM_DURATION_S", "1200")),
        help="Simulasyon adim sayisi (varsayilan: SIM_DURATION_S veya 1200)",
    )
    parser.add_argument(
        "--step-delay",
        type=float,
        default=None,
        help="Adim arasi bekleme (sn; verilmezse SIM_STEP_DELAY_MS/1000, dry-run'da 0)",
    )
    parser.add_argument(
        "--sync-mode",
        dest="sync_mode",
        action="store_true",
        default=None,
        help="Adaptive modda her pencere sinirinda komut bekle (oncelik: CLI > SYNC_MODE > thresholds.yaml)",
    )
    parser.add_argument(
        "--no-sync-mode",
        dest="sync_mode",
        action="store_false",
        help="SYNC_MODE kapat (canli demo / asenkron mod)",
    )
    parser.add_argument(
        "--command-wait-ms",
        type=int,
        default=None,
        help="SYNC_MODE pencere siniri komut bekleme ust siniri (ms; oncelik: CLI > COMMAND_WAIT_MS > thresholds.yaml)",
    )
    parser.add_argument(
        "--config-dir",
        default=None,
        help="Sozlesme ve esik dizini (oncelik: CLI > CONFIG_DIR > /opt/configs > ./configs)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Kafka'ya baglanmadan JSON mesajlarini uret ve sema dogrulamasi yap",
    )
    parser.add_argument(
        "--save-sumo-outputs",
        dest="save_sumo_outputs",
        action="store_true",
        default=None,
        help="SUMO tripinfo/summary/queue XML ciktilarini kaydet (oncelik: CLI > SAVE_SUMO_OUTPUTS > false)",
    )
    parser.add_argument(
        "--no-save-sumo-outputs",
        dest="save_sumo_outputs",
        action="store_false",
        help="SUMO XML cikti kaydini devre disi birak",
    )
    parser.add_argument(
        "--outputs-dir",
        default=None,
        help="SUMO XML cikti klasoru (oncelik: CLI > SUMO_OUTPUTS_DIR > sumo/outputs)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    args = build_arg_parser().parse_args(argv)

    run_id = args.run_id.strip() or f"{args.scenario}_{args.mode}_seed{args.seed}_{int(time.time())}"
    cfg_dir = resolve_config_dir(args.config_dir)
    lanes = load_lane_map(DEFAULT_LANE_MAP)
    topic = load_raw_topic_name(cfg_dir / "topics.yaml")
    schemas = load_schemas(cfg_dir / "schemas.json")
    raw_schema = schemas[topic]
    control_cfg = load_control_config(
        config_dir=str(cfg_dir),
        cli_sync_mode=args.sync_mode,
        cli_command_wait_ms=args.command_wait_ms,
    )
    save_outputs = resolve_save_sumo_outputs(args.save_sumo_outputs)
    outputs_dir = resolve_outputs_dir(args.outputs_dir)

    command_applier: TraciCommandApplier | None = None
    if args.dry_run:
        sink: MessageSink = DryRunMessageSink(raw_schema, sample_limit=2)
        effective_sync_mode = False
    else:
        sink = KafkaMessageSink(args.kafka_bootstrap)
        effective_sync_mode = control_cfg.sync_mode and (args.mode == "adaptive")
        if args.mode == "adaptive":
            cmd_consumer = KafkaCommandConsumer(
                bootstrap_servers=args.kafka_bootstrap,
                topic=control_cfg.commands_topic,
                group_id=f"producer-applier-{run_id}",
            )
            command_applier = TraciCommandApplier(
                run_id=run_id,
                scenario=args.scenario,
                control_mode=args.mode,
                seed=args.seed,
                control_cfg=control_cfg,
                command_source=cmd_consumer,
                decision_sink=sink,
                command_schema=schemas[control_cfg.commands_topic],
                decision_schema=schemas[control_cfg.decisions_topic],
                junction_tls_map={l.junction_id: l.tls_id for l in lanes},
            )

    step_delay_s = resolve_step_delay(args.step_delay, dry_run=args.dry_run)

    producer = TrafficProducer(
        scenario=args.scenario,
        seed=args.seed,
        control_mode=args.mode,
        run_id=run_id,
        sink=sink,
        topic=topic,
        lanes=lanes,
        sumo_binary=resolve_sumo_binary(args.sumo_binary),
        max_steps=args.max_steps,
        step_delay=step_delay_s,
        save_sumo_outputs=save_outputs,
        outputs_dir=outputs_dir,
        command_applier=command_applier,
        sync_mode=effective_sync_mode,
        command_wait_ms=control_cfg.command_wait_ms,
        window_size_sim_s=control_cfg.window_size_sim_s,
    )

    summary = producer.run()

    if isinstance(sink, DryRunMessageSink):
        print(
            f"[DRY-RUN OK] run_id={summary['run_id']} | adim={summary['steps_executed']} | "
            f"mesaj={sink.total_count} | hata={sink.error_count} | "
            f"kavsaklar={sorted(sink.junctions_seen)} | serit_sayisi={len(sink.lanes_seen)} | "
            f"yaklasimlar={sorted(sink.approaches_seen)} | sure={summary['elapsed_s']}s"
        )
        print("ORNEK JSON MESAJLARI:")
        for idx, sample in enumerate(sink.samples, start=1):
            print(f"--- Ornek {idx} ---")
            print(json.dumps(sample, ensure_ascii=False, indent=2))
    elif isinstance(sink, KafkaMessageSink):
        print(
            f"[KAFKA OK] run_id={summary['run_id']} | topic={topic} | "
            f"teslim_edilen={sink.delivered_count} | sure={summary['elapsed_s']}s"
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
