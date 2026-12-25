"""traffic.control.decisions -> ClickHouse (signal_changes + system_latency).

Mesajlar kucuk gruplar halinde yazilir; yazma basarili olunca offset commit edilir,
boylece servis dusup kalksa kayit kaybolmaz.
"""
import json
import logging
import os
import signal
import time

import clickhouse_connect
import yaml
from confluent_kafka import Consumer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("decision_sink")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
CH_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CH_PORT = int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123"))
CH_DB = os.getenv("CLICKHOUSE_DB", "traffic")
CH_USER = os.getenv("CLICKHOUSE_USER", "default")
CH_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")
TOPICS_FILE = os.getenv("TOPICS_FILE", "/opt/configs/topics.yaml")
BATCH_SIZE = int(os.getenv("SINK_BATCH_SIZE", "100"))
BATCH_WAIT_S = float(os.getenv("SINK_BATCH_WAIT_S", "1.0"))

CHANGE_COLS = ["run_id", "scenario", "control_mode", "seed", "junction_id",
               "applied_sim_time", "density_level", "prev_plan", "new_plan",
               "reason", "applied_ts_ms"]
LATENCY_COLS = ["run_id", "scenario", "control_mode", "seed", "junction_id",
                "applied_sim_time", "max_event_ts_ms", "spark_ts_ms",
                "decision_ts_ms", "applied_ts_ms", "e2e_latency_ms"]
# mesajda new_plan geliyor, tabloda da new_plan; ayri eslesme gerekmiyor

running = True


def stop(*_):
    global running
    running = False


def connect_clickhouse():
    while running:
        try:
            client = clickhouse_connect.get_client(
                host=CH_HOST, port=CH_PORT, username=CH_USER,
                password=CH_PASSWORD, database=CH_DB)
            client.command("SELECT 1")
            return client
        except Exception as e:  # clickhouse henuz hazir degil
            log.warning("clickhouse bekleniyor: %s", e)
            time.sleep(3)


def write_batch(client, msgs):
    changes = [[m.get(c) for c in CHANGE_COLS] for m in msgs]
    latency = [[m.get(c) for c in LATENCY_COLS] for m in msgs]
    client.insert("signal_changes", changes, column_names=CHANGE_COLS)
    client.insert("system_latency", latency, column_names=LATENCY_COLS)


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    with open(TOPICS_FILE, encoding="utf-8") as f:
        topic = yaml.safe_load(f)["topics"]["control_decisions"]

    client = connect_clickhouse()
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "decision-sink",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([topic])
    log.info("dinleniyor: %s", topic)

    batch, first_ts = [], None
    while running:
        msg = consumer.poll(0.5)
        if msg is not None:
            if msg.error():
                log.error("kafka hatasi: %s", msg.error())
            else:
                try:
                    batch.append(json.loads(msg.value().decode("utf-8")))
                    first_ts = first_ts or time.time()
                except ValueError:
                    log.warning("bozuk json atlandi")

        due = batch and (len(batch) >= BATCH_SIZE or time.time() - first_ts >= BATCH_WAIT_S)
        if due:
            try:
                write_batch(client, batch)
                consumer.commit(asynchronous=False)
                log.info("%d kayit yazildi", len(batch))
                batch, first_ts = [], None
            except Exception as e:
                log.error("yazma hatasi, tekrar denenecek: %s", e)
                time.sleep(2)

    if batch:
        try:
            write_batch(client, batch)
            consumer.commit(asynchronous=False)
        except Exception as e:
            log.error("kapanirken yazilamadi: %s", e)
    consumer.close()


if __name__ == "__main__":
    main()
