"""Karar servisi yapilandirma, esik ve ortam degiskeni okuyucusu.

Tum topic adlari, esik degerleri, hysteresis bantlari, ardisik pencere sayilari,
cooldown suresi ve sinyal plani adlari configs/*.yaml dosyalarindan yuklenir.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import yaml
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def resolve_config_dir(cli_config_dir: str | None = None) -> Path:
    """Yapilandirma dizinini CLI > CONFIG_DIR > /opt/configs (Docker) > ./configs sirasiyla cozer."""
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
class ThresholdRules:
    high_enter_queue_sum: float
    high_enter_occupancy_pct: float
    high_enter_max_speed_mps: float
    high_exit_queue_sum: float
    high_exit_occupancy_pct: float
    medium_enter_queue_sum: float
    medium_enter_occupancy_pct: float
    medium_exit_queue_sum: float
    medium_exit_occupancy_pct: float


@dataclass(frozen=True)
class PlanNames:
    low: str
    medium: str
    high_main: str
    high_side: str
    initial_fixed: str = "PLAN_FIXED"


@dataclass(frozen=True)
class DecisionConfig:
    config_dir: Path
    input_topic: str
    output_topic: str
    window_size_sim_s: int
    consecutive_windows_up: int
    consecutive_windows_down: int
    cooldown_sim_s: float
    thresholds: ThresholdRules
    plans: PlanNames
    kafka_bootstrap: str
    kafka_group_id: str
    target_run_id: str
    log_level: str


def load_decision_config(
    config_dir: str | None = None,
    kafka_bootstrap: str | None = None,
    kafka_group_id: str | None = None,
    target_run_id: str | None = None,
    log_level: str | None = None,
) -> DecisionConfig:
    """configs/topics.yaml ve configs/thresholds.yaml dosyalarindan DecisionConfig uretir."""
    load_dotenv(PROJECT_ROOT / ".env")
    cfg_dir = resolve_config_dir(config_dir)

    with (cfg_dir / "topics.yaml").open("r", encoding="utf-8") as fh:
        topics_cfg = yaml.safe_load(fh)
    with (cfg_dir / "thresholds.yaml").open("r", encoding="utf-8") as fh:
        th_cfg = yaml.safe_load(fh)

    w = th_cfg["window"]
    c = th_cfg["control"]
    t = th_cfg["thresholds"]
    p = th_cfg["plans"]

    rules = ThresholdRules(
        high_enter_queue_sum=float(t["high_enter"]["queue_sum"]),
        high_enter_occupancy_pct=float(t["high_enter"]["occupancy_pct"]),
        high_enter_max_speed_mps=float(t["high_enter"]["max_speed_mps"]),
        high_exit_queue_sum=float(t["high_exit"]["queue_sum"]),
        high_exit_occupancy_pct=float(t["high_exit"]["occupancy_pct"]),
        medium_enter_queue_sum=float(t["medium_enter"]["queue_sum"]),
        medium_enter_occupancy_pct=float(t["medium_enter"]["occupancy_pct"]),
        medium_exit_queue_sum=float(t["medium_exit"]["queue_sum"]),
        medium_exit_occupancy_pct=float(t["medium_exit"]["occupancy_pct"]),
    )
    plans = PlanNames(
        low=str(p["low"]),
        medium=str(p["medium"]),
        high_main=str(p["high_main"]),
        high_side=str(p["high_side"]),
    )

    return DecisionConfig(
        config_dir=cfg_dir,
        input_topic=str(topics_cfg["topics"]["metrics_windowed"]),
        output_topic=str(topics_cfg["topics"]["control_commands"]),
        window_size_sim_s=int(w["size_sim_s"]),
        consecutive_windows_up=int(w["consecutive_windows_up"]),
        consecutive_windows_down=int(w["consecutive_windows_down"]),
        cooldown_sim_s=float(c["cooldown_sim_s"]),
        thresholds=rules,
        plans=plans,
        kafka_bootstrap=kafka_bootstrap or os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
        kafka_group_id=kafka_group_id or os.getenv("KAFKA_GROUP_ID", "decision-service"),
        target_run_id=(
            target_run_id.strip()
            if target_run_id is not None
            else os.getenv("TARGET_RUN_ID", "").strip()
        ),
        log_level=(log_level or os.getenv("LOG_LEVEL", "INFO")).upper(),
    )
