"""foreachBatch cift yazici (Kafka traffic.metrics.windowed + ClickHouse HTTP)."""

from __future__ import annotations

import json
import logging
import time
from typing import Any, Protocol

from pyspark.sql import DataFrame

from spark_streaming.schemas import WINDOWED_METRICS_COLUMNS

try:
    from confluent_kafka import Producer as ConfluentProducer
except ImportError:  # pragma: no cover
    ConfluentProducer = None  # type: ignore[assignment]

try:
    import clickhouse_connect
except ImportError:  # pragma: no cover
    clickhouse_connect = None  # type: ignore[assignment]

LOGGER = logging.getLogger("spark_sinks")


class WindowedKafkaWriter(Protocol):
    def write_records(self, topic: str, records: list[dict[str, Any]]) -> int: ...

    def close(self) -> None: ...


class WindowedClickHouseWriter(Protocol):
    def write_records(self, records: list[dict[str, Any]]) -> int: ...

    def close(self) -> None: ...


class KafkaWindowedSink:
    """confluent-kafka ile traffic.metrics.windowed topic'ine key=junction_id yazar."""

    def __init__(self, bootstrap_servers: str) -> None:
        if ConfluentProducer is None:
            raise RuntimeError("confluent-kafka kurulu degil.")
        self._errors = 0
        self._producer = ConfluentProducer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": "spark-windowed-metrics-sink",
                "acks": "all",
                "linger.ms": 5,
            }
        )

    def _on_delivery(self, err: Any, _msg: Any) -> None:
        if err is not None:
            self._errors += 1
            LOGGER.error("Kafka windowed teslimat hatasi: %s", err)

    def write_records(self, topic: str, records: list[dict[str, Any]]) -> int:
        self._errors = 0
        for rec in records:
            key = str(rec["junction_id"]).encode("utf-8")
            payload = json.dumps(rec, ensure_ascii=False).encode("utf-8")
            self._producer.produce(
                topic=topic,
                key=key,
                value=payload,
                callback=self._on_delivery,
            )
            self._producer.poll(0)
        remaining = self._producer.flush(10.0)
        if remaining > 0:
            LOGGER.warning("Kafka flush sonrasi bekleyen mesaj: %d", remaining)
        if self._errors > 0:
            raise RuntimeError(f"Kafka windowed yaziminda {self._errors} hata olustu.")
        return len(records)

    def close(self) -> None:
        self._producer.flush(5.0)


class ClickHouseMetricsSink:
    """clickhouse-connect (HTTP 8123) ile traffic.junction_metrics tablosuna 17 kolon yazar.

    NOT: 'ts' kolonu MATERIALIZED oldugu icin INSERT kolon listesinde yer almaz.
    """

    def __init__(
        self,
        host: str,
        port: int = 8123,
        database: str = "traffic",
        username: str = "default",
        password: str = "",
        table: str = "junction_metrics",
        client: Any | None = None,
    ) -> None:
        self._database = database
        self._table = table
        self._columns = list(WINDOWED_METRICS_COLUMNS)
        if client is not None:
            self._client = client
        else:
            if clickhouse_connect is None:
                raise RuntimeError("clickhouse-connect kurulu degil.")
            self._client = clickhouse_connect.get_client(
                host=host,
                port=port,
                database=database,
                username=username,
                password=password,
            )

    def write_records(self, records: list[dict[str, Any]]) -> int:
        if not records:
            return 0
        rows = [[rec[col] for col in self._columns] for rec in records]
        self._client.insert(
            table=self._table,
            data=rows,
            column_names=self._columns,
            database=self._database,
        )
        return len(rows)

    def close(self) -> None:
        close_fn = getattr(self._client, "close", None)
        if callable(close_fn):
            close_fn()


def row_to_windowed_dict(row: Any, spark_ts_ms: int) -> dict[str, Any]:
    """PySpark Row nesnesini 17 alanlik temiz JSON/ClickHouse sozlugune cevirir."""
    return {
        "run_id": str(row["run_id"]),
        "scenario": str(row["scenario"]),
        "control_mode": str(row["control_mode"]),
        "seed": int(row["seed"]),
        "junction_id": str(row["junction_id"]),
        "window_start_sim_s": float(row["window_start_sim_s"]),
        "window_end_sim_s": float(row["window_end_sim_s"]),
        "max_event_ts_ms": int(row["max_event_ts_ms"]),
        "spark_ts_ms": int(spark_ts_ms),
        "record_count": int(row["record_count"]),
        "total_queue": float(row["total_queue"]),
        "main_queue_sum": float(row["main_queue_sum"]),
        "side_queue_sum": float(row["side_queue_sum"]),
        "max_lane_queue": float(row["max_lane_queue"]),
        "avg_waiting_s": float(row["avg_waiting_s"]),
        "avg_speed_mps": float(row["avg_speed_mps"]),
        "avg_occupancy_pct": float(row["avg_occupancy_pct"]),
    }


class DualBatchWriter:
    """Spark foreachBatch geri cagrisi: once Kafka, sonra ClickHouse yazimi."""

    def __init__(
        self,
        windowed_topic: str,
        kafka_writer: WindowedKafkaWriter | None = None,
        clickhouse_writer: WindowedClickHouseWriter | None = None,
        dry_run: bool = False,
    ) -> None:
        self.windowed_topic = windowed_topic
        self.kafka_writer = kafka_writer
        self.clickhouse_writer = clickhouse_writer
        self.dry_run = dry_run
        self.total_batches = 0
        self.total_records = 0

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return

        spark_ts_ms = int(time.time() * 1000)
        rows = batch_df.collect()
        records = [row_to_windowed_dict(row, spark_ts_ms) for row in rows]
        if not records:
            return

        if self.dry_run:
            LOGGER.info(
                "[DRY-RUN] batch=%d kayit=%d ornek=%s",
                batch_id,
                len(records),
                json.dumps(records[0], ensure_ascii=False),
            )
            self.total_batches += 1
            self.total_records += len(records)
            return

        if self.kafka_writer is not None:
            sent = self.kafka_writer.write_records(self.windowed_topic, records)
            LOGGER.info("batch=%d Kafka (%s) yazildi: %d kayit", batch_id, self.windowed_topic, sent)

        if self.clickhouse_writer is not None:
            inserted = self.clickhouse_writer.write_records(records)
            LOGGER.info(
                "batch=%d ClickHouse (traffic.junction_metrics) yazildi: %d kayit",
                batch_id,
                inserted,
            )

        self.total_batches += 1
        self.total_records += len(records)
