"""Spark Structured Streaming yapilandirma ve ortam degiskeni okuyucusu."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Alanya koridoru varsayilan yaklasim serit sayilari (Docker icinde lane_map.json mount degilse fallback)
DEFAULT_JUNCTION_LANE_COUNTS: dict[str, tuple[int, int]] = {
    "K1": (4, 1),  # (main_lane_count, side_lane_count)
    "K2": (3, 2),
    "K3": (2, 1),
}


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


def load_junction_lane_counts(lane_map_path: Path | None = None) -> dict[str, tuple[int, int]]:
    """sumo/network/lane_map.json dosyasindan her kavsagin (main, side) serit sayilarini okur."""
    candidates = [
        lane_map_path,
        PROJECT_ROOT / "sumo" / "network" / "lane_map.json",
        Path("/opt/sumo/network/lane_map.json"),
    ]
    for candidate in candidates:
        if candidate is not None and candidate.exists():
            with candidate.open("r", encoding="utf-8") as fh:
                data = json.load(fh)
            counts: dict[str, tuple[int, int]] = {}
            for jid, jinfo in data.get("junctions", {}).items():
                lanes = jinfo.get("lanes", [])
                main_cnt = sum(1 for item in lanes if item.get("approach") == "main")
                side_cnt = sum(1 for item in lanes if item.get("approach") == "side")
                counts[jid] = (max(1, main_cnt), max(1, side_cnt))
            if counts:
                return counts
    return dict(DEFAULT_JUNCTION_LANE_COUNTS)


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name, "").strip().lower()
    if not raw:
        return default
    return raw in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class SparkStreamingConfig:
    config_dir: Path
    raw_topic: str
    windowed_topic: str
    window_size_sim_s: int
    watermark_sim_s: int
    kafka_bootstrap: str
    clickhouse_host: str
    clickhouse_http_port: int
    clickhouse_db: str
    clickhouse_user: str
    clickhouse_password: str
    checkpoint_dir: str
    reset_checkpoint: bool = False
    target_run_id: str = ""
    driver_memory: str = "1g"
    trigger_interval: str = "1 second"
    starting_offsets: str = "latest"
    disable_clickhouse: bool = False
    dry_run: bool = False
    junction_lane_counts: dict[str, tuple[int, int]] = field(
        default_factory=lambda: dict(DEFAULT_JUNCTION_LANE_COUNTS)
    )


def load_streaming_config(
    config_dir: str | None = None,
    kafka_bootstrap: str | None = None,
    clickhouse_host: str | None = None,
    clickhouse_http_port: int | None = None,
    checkpoint_dir: str | None = None,
    reset_checkpoint: bool | None = None,
    target_run_id: str | None = None,
    driver_memory: str | None = None,
    starting_offsets: str | None = None,
    disable_clickhouse: bool = False,
    dry_run: bool = False,
) -> SparkStreamingConfig:
    """topics.yaml, thresholds.yaml ve ortam degiskenlerinden yapilandirma olusturur."""
    load_dotenv(PROJECT_ROOT / ".env")
    cfg_dir = resolve_config_dir(config_dir)

    with (cfg_dir / "topics.yaml").open("r", encoding="utf-8") as fh:
        topics_cfg = yaml.safe_load(fh)
    with (cfg_dir / "thresholds.yaml").open("r", encoding="utf-8") as fh:
        thresholds_cfg = yaml.safe_load(fh)

    window_cfg = thresholds_cfg["window"]

    return SparkStreamingConfig(
        config_dir=cfg_dir,
        raw_topic=str(topics_cfg["topics"]["raw_junction"]),
        windowed_topic=str(topics_cfg["topics"]["metrics_windowed"]),
        window_size_sim_s=int(window_cfg["size_sim_s"]),
        watermark_sim_s=int(window_cfg["watermark_sim_s"]),
        kafka_bootstrap=kafka_bootstrap or os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
        clickhouse_host=clickhouse_host or os.getenv("CLICKHOUSE_HOST", "clickhouse"),
        clickhouse_http_port=int(
            clickhouse_http_port
            if clickhouse_http_port is not None
            else os.getenv("CLICKHOUSE_HTTP_PORT", "8123")
        ),
        clickhouse_db=os.getenv("CLICKHOUSE_DB", "traffic"),
        clickhouse_user=os.getenv("CLICKHOUSE_USER", "default"),
        clickhouse_password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        checkpoint_dir=checkpoint_dir or os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoints"),
        reset_checkpoint=(
            reset_checkpoint
            if reset_checkpoint is not None
            else _env_bool("RESET_CHECKPOINT", False)
        ),
        target_run_id=(
            target_run_id.strip()
            if target_run_id is not None
            else os.getenv("TARGET_RUN_ID", "").strip()
        ),
        driver_memory=driver_memory or os.getenv("SPARK_DRIVER_MEMORY", "1g"),
        trigger_interval=os.getenv("SPARK_TRIGGER_INTERVAL", "1 second"),
        starting_offsets=starting_offsets or os.getenv("SPARK_STARTING_OFFSETS", "latest"),
        disable_clickhouse=disable_clickhouse,
        dry_run=dry_run,
        junction_lane_counts=load_junction_lane_counts(),
    )
