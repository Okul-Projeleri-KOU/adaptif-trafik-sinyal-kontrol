# Eşik Tabanlı Adaptif Trafik Sinyal Karar Servisi

Bu servis, Spark Structured Streaming tarafından `traffic.metrics.windowed` Kafka topic'ine yazılan 10 saniyelik kavşak metriklerini dinler; `configs/thresholds.yaml` kurallarına göre yoğunluk seviyesini (`LOW`, `MEDIUM`, `HIGH`) belirleyip yalnızca plan değişikliği gerektiğinde `traffic.control.commands` topic'ine (`key = junction_id`) komut yayınlar.

## Karar Kuralları (`configs/thresholds.yaml`)

- **Durum izolasyonu:** Her `(run_id, junction_id)` çifti için bağımsız durum tutulur; sabit zamanlı (`control_mode="fixed"`) akışlarda komut üretilmez.
- **Yukarı geçiş (`consecutive_windows_up = 3`):** Ardışık 3 pencere boyunca `medium_enter` (`queue_sum >= 6.0` veya `occupancy_pct >= 35.0`) ya da `high_enter` (`queue_sum >= 12.0` veya `occupancy_pct >= 65.0` veya trafikli pencerede `avg_speed_mps <= 5.0`) koşulu sağlanınca seviye yükselir.
- **Hysteresis ve aşağı geçiş (`consecutive_windows_down = 2`):** Ara bantta (`exit < değer < enter`) mevcut seviye korunarak salınım engellenir; ardışık 2 pencere boyunca `high_exit` (`queue_sum <= 7.0` ve `occupancy_pct <= 45.0`) ya da `medium_exit` (`queue_sum <= 3.0` ve `occupancy_pct <= 20.0`) alt bandında kalınınca seviye düşer.
- **Cooldown (`cooldown_sim_s = 40`):** Duvar saati yerine pencere simülasyon zamanı (`window_end_sim_s`) üzerinden 40 sn geçmeden yeni plan değişikliği komutu üretilmez.
- **Yön seçimi (`HIGH`):** `main_queue_sum >= side_queue_sum` ise `PLAN_HIGH_MAIN`, `side_queue_sum > main_queue_sum` ise `PLAN_HIGH_SIDE` seçilir; `HIGH` içinde baskın yön tersine dönerse ardışık pencere ve cooldown kurallarıyla yön değiştirilir.

## Dosya Yapısı

- `config.py` — `configs/topics.yaml`, `configs/thresholds.yaml` ve ortam değişkeni okuyucusu
- `schema_validator.py` — `traffic.metrics.windowed` (17 alan) ve `traffic.control.commands` (10 alan) doğrulayıcısı
- `decision_engine.py` — Kafka bağımlılığı olmayan saf Python durumlu karar motoru
- `service.py` — `confluent-kafka` tabanlı canlı dinleyici + `--dry-run` / `--input-jsonl` çevrimdışı mod
- `test_decision_service.py` — Eşik, hysteresis, ardışık pencere, cooldown, yön seçimi, izolasyon ve şema testleri

## Kurulum ve Çalıştırma

```bash
.venv/bin/pip install -r decision_service/requirements.txt
```

### Birim Testleri
```bash
.venv/bin/python -m unittest decision_service/test_decision_service.py -v
```

### Canlı Kafka ile Çalıştırma (Host bilgisayardan)
```bash
.venv/bin/python decision_service/service.py \
  --kafka-bootstrap localhost:9094 \
  --group-id decision-service
```

### Çevrimdışı JSONL Simülasyon Modu
```bash
.venv/bin/python decision_service/service.py --input-jsonl /yol/ornek_pencereler.jsonl
```

## Ortam Değişkenleri

| Değişken | Varsayılan | Açıklama |
|---|---|---|
| `CONFIG_DIR` | `/opt/configs` veya `./configs` | Sözleşme ve eşik dosyaları dizini |
| `KAFKA_BOOTSTRAP` | `kafka:9092` | Kafka adresi (host: `localhost:9094`) |
| `KAFKA_GROUP_ID` | `decision-service` | Kafka consumer group kimliği |
| `TARGET_RUN_ID` | `""` (tümü) | Opsiyonel `run_id` filtresi |
| `LOG_LEVEL` | `INFO` | Log seviyesi |
