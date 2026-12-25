"""Kafka komut dinleyici ve TraCI sinyal plani uygulayici (traffic.control.commands -> decisions).

Bu modul decision_service/ paketinden hicbir import yapmaz; yalnizca configs/
altindaki ortak sozlesmeler uzerinden haberlesir.
"""

from __future__ import annotations

import json
import logging
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Protocol

import traci
import yaml

from producer.schema_validator import validate_command_record, validate_decision_record

try:
    from confluent_kafka import Consumer as ConfluentConsumer
except ImportError:  # pragma: no cover
    ConfluentConsumer = None  # type: ignore[assignment]

LOGGER = logging.getLogger("command_applier")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_TOPICS_FILE = PROJECT_ROOT / "configs" / "topics.yaml"
DEFAULT_THRESHOLDS_FILE = PROJECT_ROOT / "configs" / "thresholds.yaml"


def resolve_config_dir(cli_config_dir: str | None = None) -> Path:
    """Yapilandirma dizinini CLI > CONFIG_DIR > /opt/configs (varsa) > ./configs sirasiyla cozer."""
    if cli_config_dir and cli_config_dir.strip():
        return Path(cli_config_dir.strip())
    env_dir = os.getenv("CONFIG_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    docker_cfg = Path("/opt/configs")
    if docker_cfg.exists():
        return docker_cfg
    return PROJECT_ROOT / "configs"


@dataclass(frozen=True)
class ControlConfig:
    commands_topic: str
    decisions_topic: str
    window_size_sim_s: int
    sync_mode: bool
    command_wait_ms: int
    valid_plans: frozenset[str]


def _parse_bool(raw: str | None, default: bool) -> bool:
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def load_control_config(
    topics_path: Path | None = None,
    thresholds_path: Path | None = None,
    config_dir: str | None = None,
    cli_sync_mode: bool | None = None,
    cli_command_wait_ms: int | None = None,
) -> ControlConfig:
    """configs/topics.yaml ve configs/thresholds.yaml dosyalarindan kontrol ayarlarini okur.

    Oncelik: CLI > ENV (SYNC_MODE, COMMAND_WAIT_MS) > thresholds.yaml.
    """
    cfg_dir = resolve_config_dir(config_dir)
    t_path = topics_path if topics_path is not None else (cfg_dir / "topics.yaml")
    th_path = thresholds_path if thresholds_path is not None else (cfg_dir / "thresholds.yaml")

    with t_path.open("r", encoding="utf-8") as fh:
        topics_cfg = yaml.safe_load(fh)
    with th_path.open("r", encoding="utf-8") as fh:
        th_cfg = yaml.safe_load(fh)

    ctrl = th_cfg["control"]
    win = th_cfg["window"]
    plans_map = th_cfg["plans"]

    yaml_sync = bool(ctrl.get("sync_mode", True))
    yaml_wait_ms = int(ctrl.get("command_wait_ms", 2000))

    if cli_sync_mode is not None:
        sync_mode = cli_sync_mode
    else:
        sync_mode = _parse_bool(os.getenv("SYNC_MODE"), yaml_sync)

    if cli_command_wait_ms is not None:
        command_wait_ms = max(0, int(cli_command_wait_ms))
    else:
        env_wait = os.getenv("COMMAND_WAIT_MS", "").strip()
        command_wait_ms = max(0, int(env_wait)) if env_wait else yaml_wait_ms

    valid_plans = frozenset(str(v) for v in plans_map.values()) | frozenset({"PLAN_FIXED"})

    return ControlConfig(
        commands_topic=str(topics_cfg["topics"]["control_commands"]),
        decisions_topic=str(topics_cfg["topics"]["control_decisions"]),
        window_size_sim_s=int(win["size_sim_s"]),
        sync_mode=sync_mode,
        command_wait_ms=command_wait_ms,
        valid_plans=valid_plans,
    )


class CommandSource(Protocol):
    """traffic.control.commands kaynagi (gercek Kafka veya test mock)."""

    def poll_commands(self, timeout_s: float = 0.0) -> list[dict[str, Any]]: ...

    def close(self) -> None: ...


class DecisionSink(Protocol):
    def send(self, topic: str, key: str, record: dict[str, Any]) -> None: ...

    def flush(self) -> None: ...


class KafkaCommandConsumer:
    """confluent-kafka uzerinden traffic.control.commands topic'ini non-blocking veya timeout ile yoklar."""

    def __init__(self, bootstrap_servers: str, topic: str, group_id: str) -> None:
        if ConfluentConsumer is None:
            raise RuntimeError("confluent-kafka kurulu degil.")
        self._topic = topic
        self._consumer = ConfluentConsumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "auto.offset.reset": "latest",
                "enable.auto.commit": True,
            }
        )
        self._consumer.subscribe([topic])

    def poll_commands(self, timeout_s: float = 0.0) -> list[dict[str, Any]]:
        commands: list[dict[str, Any]] = []
        deadline = time.monotonic() + max(0.0, timeout_s)

        while True:
            remaining = max(0.0, deadline - time.monotonic()) if timeout_s > 0 else 0.0
            poll_t = min(0.05, remaining) if timeout_s > 0 else 0.0
            msg = self._consumer.poll(poll_t)
            if msg is None:
                if commands or time.monotonic() >= deadline:
                    break
                continue
            if msg.error():
                LOGGER.warning("Kafka komut okuma hatasi: %s", msg.error())
                if time.monotonic() >= deadline:
                    break
                continue
            try:
                cmd = json.loads(msg.value().decode("utf-8"))
                commands.append(cmd)
            except Exception as exc:
                LOGGER.warning("Bozuk komut JSON'u atlandi: %s", exc)
            # Kuyrukta bekleyen diger hazir komutlari da non-blocking bosalt
            while True:
                extra = self._consumer.poll(0.0)
                if extra is None or extra.error():
                    break
                try:
                    commands.append(json.loads(extra.value().decode("utf-8")))
                except Exception as exc:
                    LOGGER.warning("Bozuk komut JSON'u atlandi: %s", exc)
            break

        return commands

    def close(self) -> None:
        try:
            self._consumer.close()
        except Exception as exc:  # pragma: no cover
            LOGGER.warning("Command consumer kapatma uyarisi: %s", exc)


class TraciCommandApplier:
    """Gelen kontrol komutlarini dogrular, TraCI setProgram ile uygular ve decisions topic'ine yazar."""

    def __init__(
        self,
        run_id: str,
        scenario: str,
        control_mode: str,
        seed: int,
        control_cfg: ControlConfig,
        command_source: CommandSource,
        decision_sink: DecisionSink,
        command_schema: dict[str, Any],
        decision_schema: dict[str, Any],
        junction_tls_map: dict[str, str] | None = None,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self.run_id = run_id
        self.scenario = scenario
        self.control_mode = control_mode
        self.seed = int(seed)
        self.control_cfg = control_cfg
        self.command_source = command_source
        self.decision_sink = decision_sink
        self.command_schema = command_schema
        self.decision_schema = decision_schema
        self.junction_tls_map = junction_tls_map or {"K1": "K1", "K2": "K2", "K3": "K3"}
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))

        self.applied_count = 0
        self.ignored_run_id_count = 0
        self.invalid_count = 0
        self.e2e_latencies_ms: list[int] = []
        self.wait_samples_ms: list[float] = []

    def apply_command(self, cmd: dict[str, Any], applied_sim_time: float) -> dict[str, Any] | None:
        errors = validate_command_record(cmd, self.command_schema)
        if errors:
            self.invalid_count += 1
            LOGGER.warning("Gecersiz komut semasi atlandi: %s", "; ".join(errors))
            return None

        if str(cmd["run_id"]) != self.run_id:
            self.ignored_run_id_count += 1
            LOGGER.debug(
                "Farkli run_id komutu yok sayildi: beklenen=%s gelen=%s",
                self.run_id,
                cmd["run_id"],
            )
            return None

        junction_id = str(cmd["junction_id"])
        target_plan = str(cmd["target_plan"])
        if target_plan not in self.control_cfg.valid_plans:
            self.invalid_count += 1
            LOGGER.warning("Tanimsiz hedef plan atlandi: %s (%s)", target_plan, junction_id)
            return None

        tls_id = self.junction_tls_map.get(junction_id, junction_id)
        try:
            traci.trafficlight.setProgram(tls_id, target_plan)
            actual_plan = str(traci.trafficlight.getProgram(tls_id))
            if actual_plan != target_plan:
                LOGGER.warning(
                    "setProgram sonrasi aktif plan farkli gorundu (%s): beklenen=%s aktif=%s",
                    junction_id,
                    target_plan,
                    actual_plan,
                )
        except Exception as exc:
            LOGGER.error("TraCI setProgram hatasi (%s -> %s): %s", junction_id, target_plan, exc)
            return None

        decision_ts_ms = int(cmd["decision_ts_ms"])
        max_event_ts_ms = int(cmd["max_event_ts_ms"])
        applied_ts_ms = max(int(self._clock_ms()), decision_ts_ms)
        e2e_latency_ms = max(0, applied_ts_ms - max_event_ts_ms)

        decision: dict[str, Any] = {
            "run_id": self.run_id,
            "scenario": self.scenario,
            "control_mode": self.control_mode,
            "seed": self.seed,
            "junction_id": junction_id,
            "applied_sim_time": float(applied_sim_time),
            "density_level": str(cmd["density_level"]),
            "prev_plan": str(cmd["prev_plan"]),
            "new_plan": target_plan,
            "reason": str(cmd["reason"]),
            "max_event_ts_ms": max_event_ts_ms,
            "spark_ts_ms": int(cmd["spark_ts_ms"]),
            "decision_ts_ms": decision_ts_ms,
            "applied_ts_ms": applied_ts_ms,
            "e2e_latency_ms": e2e_latency_ms,
        }

        dec_errors = validate_decision_record(decision, self.decision_schema)
        if dec_errors:
            raise ValueError(f"Karar cikis sema hatasi: {'; '.join(dec_errors)}")

        self.decision_sink.send(self.control_cfg.decisions_topic, junction_id, decision)
        self.applied_count += 1
        self.e2e_latencies_ms.append(e2e_latency_ms)

        LOGGER.info(
            "Plan uygulandi: junction=%s t=%.1fs %s -> %s (e2e=%dms)",
            junction_id,
            applied_sim_time,
            decision["prev_plan"],
            decision["new_plan"],
            e2e_latency_ms,
        )
        return decision

    def poll_and_apply(
        self,
        applied_sim_time: float,
        timeout_s: float = 0.0,
        record_wait: bool = False,
    ) -> tuple[list[dict[str, Any]], float]:
        t0 = time.monotonic()
        commands = self.command_source.poll_commands(timeout_s=timeout_s)
        wait_ms = round((time.monotonic() - t0) * 1000.0, 2)
        if record_wait:
            self.wait_samples_ms.append(wait_ms)

        applied: list[dict[str, Any]] = []
        for cmd in commands:
            dec = self.apply_command(cmd, applied_sim_time)
            if dec is not None:
                applied.append(dec)
        return applied, wait_ms

    def get_stats(self) -> dict[str, Any]:
        total_wait = round(sum(self.wait_samples_ms), 2)
        avg_wait = round(total_wait / len(self.wait_samples_ms), 2) if self.wait_samples_ms else 0.0
        max_wait = round(max(self.wait_samples_ms), 2) if self.wait_samples_ms else 0.0
        avg_e2e = (
            round(sum(self.e2e_latencies_ms) / len(self.e2e_latencies_ms), 2)
            if self.e2e_latencies_ms
            else 0.0
        )
        return {
            "applied_commands": self.applied_count,
            "ignored_run_id_commands": self.ignored_run_id_count,
            "invalid_commands": self.invalid_count,
            "sync_waits": len(self.wait_samples_ms),
            "total_command_wait_ms": total_wait,
            "avg_command_wait_ms": avg_wait,
            "max_command_wait_ms": max_wait,
            "avg_e2e_latency_ms": avg_e2e,
        }

    def close(self) -> None:
        self.command_source.close()
