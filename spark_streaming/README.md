# Spark Structured Streaming — Pencere Tabanlı Akış Analizi

Bu modül, `traffic.raw.junction` Kafka topic'inden gelen şerit bazlı trafik olaylarını **simülasyon zamanına (`sim_time`)** göre 10 saniyelik tumbling pencerelerde (5 sn watermark, 1 sn trigger) kavşak bazında toplulaştırır ve `foreachBatch` üzerinden:

1. **Kafka** `traffic.metrics.windowed` topic'ine (`key = junction_id`, 17 alanlı JSON)
2. **ClickHouse** `traffic.junction_metrics` tablosuna (`clickhouse-connect` HTTP 8123, 17 kolon — `ts` kolonu `MATERIALIZED` olduğu için eklenmez)

yazar. Katman ayrımı gereği Spark içinde karar mantığı veya TraCI çağrısı bulunmaz.

## Dosya Yapısı

- `config.py` — `configs/topics.yaml`, `configs/thresholds.yaml`, `sumo/network/lane_map.json` ve ortam değişkeni okuyucusu
- `schemas.py` — `traffic.raw.junction` (15 alan) ve `traffic.metrics.windowed` (17 alan) şemaları ile doğrulayıcı
- `aggregator.py` — UTC `sim_time` olay zamanı, 10 sn tumbling pencereleme, `main`/`side` saniye başına ortalama kuyruk toplulaştırması ve `TARGET_RUN_ID` filtresi
- `sinks.py` — `KafkaWindowedSink`, `ClickHouseMetricsSink` ve `DualBatchWriter` (`foreachBatch`)
- `streaming_job.py` — Ana PySpark Structured Streaming giriş betiği ve v3.0 checkpoint sıfırlama
- `test_spark_streaming.py` — Yerel PySpark pencereleme, şema, `TARGET_RUN_ID` ve mock sink birim testleri

## Kurulum (Yerel `.venv`)

```bash
.venv/bin/pip install -r spark_streaming/requirements.txt
```

## Çalıştırma Komutları

### 1. Docker `spark` Konteyneri İçinde (`spark-submit`)
```bash
docker exec -it spark /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  --driver-memory 1g \
  /opt/app/streaming_job.py \
  --reset-checkpoint
```

### 2. Host Bilgisayardan (Docker Kafka `localhost:9094` ve ClickHouse `localhost:8123` ayaktayken)
```bash
.venv/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  --driver-memory 1g \
  spark_streaming/streaming_job.py \
  --kafka-bootstrap localhost:9094 \
  --clickhouse-host localhost \
  --clickhouse-port 8123 \
  --reset-checkpoint
```

### 3. Birim Testleri
```bash
.venv/bin/python -m unittest spark_streaming/test_spark_streaming.py -v
```

## Önemli Parametreler ve Ortam Değişkenleri

| Parametre | Ortam Değişkeni | Varsayılan | Açıklama |
|---|---|---|---|
| `--config-dir` | `CONFIG_DIR` | `/opt/configs` veya `./configs` | `topics.yaml` ve `thresholds.yaml` dizini |
| `--kafka-bootstrap` | `KAFKA_BOOTSTRAP` | `kafka:9092` | Kafka bootstrap adresi (host: `localhost:9094`) |
| `--clickhouse-host` | `CLICKHOUSE_HOST` | `clickhouse` | ClickHouse HTTP sunucusu |
| `--clickhouse-port` | `CLICKHOUSE_HTTP_PORT` | `8123` | ClickHouse HTTP portu |
| `--checkpoint-dir` | `SPARK_CHECKPOINT_DIR` | `/tmp/spark-checkpoints` | Spark checkpoint dizini |
| `--reset-checkpoint` | `RESET_CHECKPOINT` | `false` | v3.0 kuralı: başlangıçta checkpoint dizinini temizler |
| `--run-id` | `TARGET_RUN_ID` | `""` (tümü) | Opsiyonel `run_id` filtresi |
| `--driver-memory` | `SPARK_DRIVER_MEMORY` | `1g` | Spark sürücü belleği (`1536m` konteyner bütçesiyle uyumlu) |
| `--disable-clickhouse` | — | Kapalı | ClickHouse yazımını devre dışı bırakır |
| `--dry-run` | — | Kapalı | Kafka ve ClickHouse'a yazmadan loglar |
