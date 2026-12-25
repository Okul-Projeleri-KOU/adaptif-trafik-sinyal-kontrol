#!/usr/bin/env python3
"""
Kafka Karar Servisi (traffic.metrics.windowed -> traffic.control.commands).

Spark'in urettigi 10 sn pencere metriklerini dinler, ThresholdDecisionEngine ile
degerlendirir ve yalnizca plan degisikligi gerektiginde key=junction_id ile
traffic.control.commands topic'ine JSON komut yayinlar.
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
from pathlib import Path
from typing import Any, Protocol

try:
    from confluent_kafka import Consumer as ConfluentConsumer
    from confluent_kafka import Producer as ConfluentProducer
except ImportError:  # pragma: no cover
    ConfluentConsumer = None  # type: ignore[assignment]
    ConfluentProducer = None  # type: ignore[assignment]

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from decision_service.config import DecisionConfig, load_decision_config  # noqa: E402
from decision_service.decision_engine import ThresholdDecisionEngine  # noqa: E402
from decision_service.schema_validator import load_schemas, validate_message  # noqa: E402

LOGGER = logging.getLogger("decision_service")


class CommandPublisher(Protocol):
    def publish(self, topic: str, key: str, command: dict[str, Any]) -> None: ...

    def flush(self) -> None: ...


class KafkaCommandPublisher:
    """confluent-kafka uzerinden traffic.control.commands topic'ine key=junction_id yayinlar."""

    def __init__(self, bootstrap_servers: str) -> None:
        if ConfluentProducer is None:
            raise RuntimeError("confluent-kafka kurulu degil.")
        self._errors = 0
        self._producer = ConfluentProducer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": "traffic-decision-service-producer",
                "acks": "all",
                "linger.ms": 5,
            }
        )

    def _on_delivery(self, err: Any, _msg: Any) -> None:
        if err is not None:
            self._errors += 1
            LOGGER.error("Kafka komut teslimat hatasi: %s", err)

    def publish(self, topic: str, key: str, command: dict[str, Any]) -> None:
        payload = json.dumps(command, ensure_ascii=False).encode("utf-8")
        self._producer.produce(
            topic=topic,
            key=key.encode("utf-8"),
            value=payload,
            callback=self._on_delivery,
        )
        self._producer.poll(0)

    def flush(self) -> None:
        self._producer.flush(5.0)
        if self._errors > 0:
            raise RuntimeError(f"Kafka komut yayininda {self._errors} hata olustu.")


class DryRunCommandPublisher:
    """Kafka'ya yazmadan uretilen komutlari kaydeder ve loglar."""

    def __init__(self) -> None:
        self.published: list[tuple[str, str, dict[str, Any]]] = []

    def publish(self, topic: str, key: str, command: dict[str, Any]) -> None:
        self.published.append((topic, key, dict(command)))
        LOGGER.info(
            "[DRY-RUN KOMUT] topic=%s key=%s %s -> %s (%s)",
            topic,
            key,
            command["prev_plan"],
            command["target_plan"],
            command["reason"],
        )

    def flush(self) -> None:
        pass


class DecisionService:
    """Giris dogrulama, karar motoru ve cikis yayini orkestrasyonu."""

    def __init__(
        self,
        cfg: DecisionConfig,
        publisher: CommandPublisher,
        engine: ThresholdDecisionEngine | None = None,
    ) -> None:
        self.cfg = cfg
        self.publisher = publisher
        self.engine = engine or ThresholdDecisionEngine(cfg)
        schemas = load_schemas(cfg.config_dir / "schemas.json")
        self.input_schema = schemas[cfg.input_topic]
        self.output_schema = schemas[cfg.output_topic]
        self.processed_count = 0
        self.command_count = 0
        self.skipped_fixed_count = 0
        self.invalid_count = 0

    def process_metric(self, metric: dict[str, Any]) -> dict[str, Any] | None:
        in_errors = validate_message(metric, self.input_schema)
        if in_errors:
            self.invalid_count += 1
            LOGGER.warning("Gecersiz giris penceresi atlandi: %s", "; ".join(in_errors))
            return None

        self.processed_count += 1

        if str(metric.get("control_mode", "")).lower() == "fixed":
            self.skipped_fixed_count += 1
            LOGGER.debug(
                "Sabit zamanli (fixed) kayit atlandi: run_id=%s junction=%s t=%s",
                metric["run_id"],
                metric["junction_id"],
                metric["window_end_sim_s"],
            )
            return None

        cmd = self.engine.evaluate(metric)
        if cmd is None:
            return None

        out_errors = validate_message(cmd, self.output_schema)
        if out_errors:
            raise ValueError(f"Cikis komut sema hatasi: {'; '.join(out_errors)}")

        self.publisher.publish(self.cfg.output_topic, cmd["junction_id"], cmd)
        self.command_count += 1
        LOGGER.info(
            "Komut uretildi: run_id=%s junction=%s t=%.1fs %s -> %s (%s)",
            cmd["run_id"],
            cmd["junction_id"],
            cmd["sim_time_trigger"],
            cmd["prev_plan"],
            cmd["target_plan"],
            cmd["reason"],
        )
        return cmd

    def process_jsonl_file(self, input_path: Path) -> list[dict[str, Any]]:
        """Cevrimdisi test icin JSONL dosyasindaki pencereleri sirayla isler."""
        commands: list[dict[str, Any]] = []
        with input_path.open("r", encoding="utf-8") as fh:
            for line in fh:
                raw = line.strip()
                if not raw:
                    continue
                metric = json.loads(raw)
                cmd = self.process_metric(metric)
                if cmd is not None:
                    commands.append(cmd)
        self.publisher.flush()
        return commands

    def run_kafka_loop(self) -> None:
        if ConfluentConsumer is None:
            raise RuntimeError("confluent-kafka kurulu degil.")

        running = True

        def _handle_signal(signum: int, _frame: Any) -> None:
            nonlocal running
            LOGGER.info("Kapatma sinyali alindi (%d), servis durduruluyor...", signum)
            running = False

        signal.signal(signal.SIGINT, _handle_signal)
        signal.signal(signal.SIGTERM, _handle_signal)

        consumer = ConfluentConsumer(
            {
                "bootstrap.servers": self.cfg.kafka_bootstrap,
                "group.id": self.cfg.kafka_group_id,
                "auto.offset.reset": "latest",
                "enable.auto.commit": True,
            }
        )
        consumer.subscribe([self.cfg.input_topic])
        LOGGER.info(
            "Karar servisi dinlemede: in=%s -> out=%s | kafka=%s | group=%s | target_run_id=%s",
            self.cfg.input_topic,
            self.cfg.output_topic,
            self.cfg.kafka_bootstrap,
            self.cfg.kafka_group_id,
            self.cfg.target_run_id or "(tumu)",
        )

        try:
            while running:
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    LOGGER.error("Kafka tuketici hatasi: %s", msg.error())
                    continue
                try:
                    metric = json.loads(msg.value().decode("utf-8"))
                except Exception as exc:
                    self.invalid_count += 1
                    LOGGER.warning("JSON ayristirma hatasi: %s", exc)
                    continue
                self.process_metric(metric)
        finally:
            consumer.close()
            self.publisher.flush()
            LOGGER.info(
                "Karar servisi kapatildi: islenen=%d komut=%d fixed_atlanan=%d gecersiz=%d",
                self.processed_count,
                self.command_count,
                self.skipped_fixed_count,
                self.invalid_count,
            )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Esik tabanli adaptif trafik sinyal karar servisi"
    )
    parser.add_argument("--config-dir", default=None, help="configs dizini (/opt/configs veya ./configs)")
    parser.add_argument("--kafka-bootstrap", default=None, help="Kafka bootstrap adresi (Docker: kafka:9092, host: localhost:9094)")
    parser.add_argument("--group-id", default=None, help="Kafka consumer group id (varsayilan: decision-service)")
    parser.add_argument("--run-id", default=None, help="Opsiyonel TARGET_RUN_ID filtresi")
    parser.add_argument("--log-level", default=None, help="Log seviyesi (INFO, DEBUG, WARNING)")
    parser.add_argument("--dry-run", action="store_true", help="Kafka'ya komut basmadan logla")
    parser.add_argument(
        "--input-jsonl",
        default=None,
        help="Cevrimdisi test icin traffic.metrics.windowed JSONL dosya yolu",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    cfg = load_decision_config(
        config_dir=args.config_dir,
        kafka_bootstrap=args.kafka_bootstrap,
        kafka_group_id=args.group_id,
        target_run_id=args.run_id,
        log_level=args.log_level,
    )
    logging.basicConfig(
        level=getattr(logging, cfg.log_level, logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    publisher: CommandPublisher = (
        DryRunCommandPublisher()
        if (args.dry_run or args.input_jsonl)
        else KafkaCommandPublisher(cfg.kafka_bootstrap)
    )
    service = DecisionService(cfg=cfg, publisher=publisher)

    if args.input_jsonl:
        cmds = service.process_jsonl_file(Path(args.input_jsonl))
        print(
            f"[OFFLINE OK] islenen={service.processed_count} | komut={len(cmds)} | "
            f"fixed_atlanan={service.skipped_fixed_count} | gecersiz={service.invalid_count}"
        )
        for idx, cmd in enumerate(cmds[:2], start=1):
            print(f"--- Ornek Komut {idx} ---")
            print(json.dumps(cmd, ensure_ascii=False, indent=2))
        return 0

    service.run_kafka_loop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
