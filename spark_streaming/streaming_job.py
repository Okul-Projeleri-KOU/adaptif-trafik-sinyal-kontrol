#!/usr/bin/env python3
"""
Spark Structured Streaming ana giris betigi.

Akis:
  Kafka (traffic.raw.junction)
    -> sim_time 10 sn tumbling pencere + 5 sn watermark (UTC)
    -> foreachBatch:
         1) Kafka (traffic.metrics.windowed, key=junction_id)
         2) ClickHouse (traffic.junction_metrics, clickhouse-connect HTTP)

KATMAN AYRIMI: Spark yalnizca analiz yapar; karar veya TraCI icermez.
"""

from __future__ import annotations

import argparse
import logging
import shutil
import sys
from pathlib import Path

from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark_streaming.aggregator import build_windowed_metrics, parse_kafka_raw_stream  # noqa: E402
from spark_streaming.config import SparkStreamingConfig, load_streaming_config  # noqa: E402
from spark_streaming.sinks import (  # noqa: E402
    ClickHouseMetricsSink,
    DualBatchWriter,
    KafkaWindowedSink,
)

LOGGER = logging.getLogger("spark_streaming_job")


def create_spark_session(app_name: str, driver_memory: str = "1g") -> SparkSession:
    """UTC zaman dilimi ve 1536m bellek butcesiyle uyumlu SparkSession olusturur."""
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def prepare_checkpoint_dir(checkpoint_dir: str, reset_checkpoint: bool) -> str:
    """v3.0 watermark kurali: istenirse kosum oncesi checkpoint dizinini temizler."""
    path = Path(checkpoint_dir)
    if reset_checkpoint and path.exists():
        LOGGER.info("v3.0 checkpoint sifirlaniyor: %s", path)
        shutil.rmtree(path)
    path.mkdir(parents=True, exist_ok=True)
    return str(path)


def run_streaming_job(cfg: SparkStreamingConfig) -> None:
    checkpoint_path = prepare_checkpoint_dir(cfg.checkpoint_dir, cfg.reset_checkpoint)
    spark = create_spark_session("adaptive-traffic-windowed-metrics", cfg.driver_memory)

    kafka_writer = None if cfg.dry_run else KafkaWindowedSink(cfg.kafka_bootstrap)
    ch_writer = (
        None
        if (cfg.dry_run or cfg.disable_clickhouse)
        else ClickHouseMetricsSink(
            host=cfg.clickhouse_host,
            port=cfg.clickhouse_http_port,
            database=cfg.clickhouse_db,
            username=cfg.clickhouse_user,
            password=cfg.clickhouse_password,
        )
    )
    batch_writer = DualBatchWriter(
        windowed_topic=cfg.windowed_topic,
        kafka_writer=kafka_writer,
        clickhouse_writer=ch_writer,
        dry_run=cfg.dry_run,
    )

    LOGGER.info(
        "Spark akisi baslatiliyor: raw=%s -> windowed=%s | kafka=%s | ch=%s:%d/%s | "
        "window=%ds watermark=%ds | target_run_id=%s | checkpoint=%s",
        cfg.raw_topic,
        cfg.windowed_topic,
        cfg.kafka_bootstrap,
        cfg.clickhouse_host,
        cfg.clickhouse_http_port,
        cfg.clickhouse_db,
        cfg.window_size_sim_s,
        cfg.watermark_sim_s,
        cfg.target_run_id or "(tumu)",
        checkpoint_path,
    )

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("subscribe", cfg.raw_topic)
        .option("startingOffsets", cfg.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    raw_df = parse_kafka_raw_stream(kafka_df)
    windowed_df = build_windowed_metrics(
        raw_df=raw_df,
        window_size_sim_s=cfg.window_size_sim_s,
        watermark_sim_s=cfg.watermark_sim_s,
        target_run_id=cfg.target_run_id,
        junction_lane_counts=cfg.junction_lane_counts,
    )

    query = (
        windowed_df.writeStream.outputMode("append")
        .trigger(processingTime=cfg.trigger_interval)
        .option("checkpointLocation", checkpoint_path)
        .foreachBatch(batch_writer)
        .start()
    )

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        LOGGER.info("Spark akisi kullanici tarafindan durduruldu.")
    finally:
        if query.isActive:
            query.stop()
        if kafka_writer is not None:
            kafka_writer.close()
        if ch_writer is not None:
            ch_writer.close()
        spark.stop()


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Spark Structured Streaming — sim_time 10 sn pencere analizi"
    )
    parser.add_argument("--config-dir", default=None, help="configs dizini (varsayilan: /opt/configs veya ./configs)")
    parser.add_argument("--kafka-bootstrap", default=None, help="Kafka bootstrap adresi (Docker: kafka:9092, host: localhost:9094)")
    parser.add_argument("--clickhouse-host", default=None, help="ClickHouse sunucu adresi")
    parser.add_argument("--clickhouse-port", type=int, default=None, help="ClickHouse HTTP portu (varsayilan: 8123)")
    parser.add_argument("--checkpoint-dir", default=None, help="Spark checkpoint dizini")
    parser.add_argument(
        "--reset-checkpoint",
        action="store_true",
        default=None,
        help="v3.0 kurali: baslamadan once checkpoint dizinini sil",
    )
    parser.add_argument("--run-id", default=None, help="Opsiyonel TARGET_RUN_ID filtresi")
    parser.add_argument("--driver-memory", default=None, help="Spark surucu bellegi (varsayilan: 1g)")
    parser.add_argument(
        "--starting-offsets",
        choices=["latest", "earliest"],
        default=None,
        help="Kafka baslangic offseti (varsayilan: latest)",
    )
    parser.add_argument("--disable-clickhouse", action="store_true", help="ClickHouse yazimini devre disi birak")
    parser.add_argument("--dry-run", action="store_true", help="Kafka ve ClickHouse'a yazmadan logla")
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    args = build_arg_parser().parse_args(argv)
    cfg = load_streaming_config(
        config_dir=args.config_dir,
        kafka_bootstrap=args.kafka_bootstrap,
        clickhouse_host=args.clickhouse_host,
        clickhouse_http_port=args.clickhouse_port,
        checkpoint_dir=args.checkpoint_dir,
        reset_checkpoint=args.reset_checkpoint,
        target_run_id=args.run_id,
        driver_memory=args.driver_memory,
        starting_offsets=args.starting_offsets,
        disable_clickhouse=args.disable_clickhouse,
        dry_run=args.dry_run,
    )
    run_streaming_job(cfg)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
