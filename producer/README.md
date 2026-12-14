# SUMO TraCI + Kafka Producer

Bu modül, seçilen SUMO trafik senaryosunu (`S1`, `S2`, `S3`) ve tohumu (`42`, `100`, `2026`) TraCI üzerinden adım adım çalıştırarak `K1`, `K2`, `K3` kavşaklarındaki 13 giriş şeridinden (`9 main`, `4 side`) gerçek zamanlı trafik metriklerini toplar ve `configs/schemas.json` sözleşmesine uygun JSON mesajları olarak `traffic.raw.junction` Kafka topic'ine yayınlar.

## Bağımlılıklar

```bash
.venv/bin/pip install -r producer/requirements.txt
```

## Çalıştırma Komutları

### 1. Dry-Run Modu (Kafka olmadan şema doğrulaması ve örnek çıktı)
```bash
.venv/bin/python producer/traci_producer.py --scenario S1 --seed 42 --mode fixed --max-steps 1200 --dry-run
```

### 2. Canlı Docker Kafka ile Çalıştırma (Host bilgisayardan)
Docker Compose yığını ayaktayken (`docker compose up -d`) Kafka dış bağlantı noktası `localhost:9094` üzerinden yayın yapılır (Docker ağı içinde `kafka:9092`):

```bash
.venv/bin/python producer/traci_producer.py \
  --scenario S2 \
  --seed 42 \
  --mode fixed \
  --kafka-bootstrap localhost:9094 \
  --max-steps 1200 \
  --step-delay 0.05
```

### 3. Doğrulama Testleri
```bash
.venv/bin/python -m unittest producer/test_producer.py -v
```

## Önemli Parametreler ve Ortam Değişkenleri

Öncelik sırası tüm ayarlarda **`CLI argümanı > .env / ortam değişkeni > varsayılan`** şeklindedir.

| Parametre | Ortam Değişkeni | Varsayılan | Açıklama |
|---|---|---|---|
| `--scenario` | `SCENARIO` | `S2` | Senaryo (`S1`, `S2`, `S3`) |
| `--seed` | `SEED` | `42` | Rastgele tohum (`42`, `100`, `2026`) |
| `--mode` | `CONTROL_MODE` | `fixed` | Kontrol modu (`fixed` veya `adaptive`) |
| `--run-id` | `RUN_ID` | Otomatik benzersiz | Koşum kimliği (`{scenario}_{mode}_seed{seed}_{ts}`) |
| `--kafka-bootstrap` | `KAFKA_BOOTSTRAP` | `localhost:9094` | Kafka bootstrap adresi (Docker ağı: `kafka:9092`) |
| `--sumo-binary` | `SUMO_BINARY` | `.venv/bin/sumo` / `sumo` | SUMO ikili dosyası (ör. yerelde `sumo-gui`) |
| `--max-steps` | `SIM_DURATION_S` | `1200` | Simülasyon adım sayısı (saniye) |
| `--step-delay` | `SIM_STEP_DELAY_MS` | `0.0` (`ms / 1000`) | Adımlar arası bekleme (`--dry-run` modunda CLI verilmezse `0.0`) |
| `--dry-run` | — | Kapalı | Kafka'ya bağlanmadan şema doğrulaması yapar |
| `--save-sumo-outputs` | — | Kapalı | XML çıktılarını `sumo/outputs/` altına kaydeder |

## Örnek `traffic.raw.junction` Mesajı (Key: `junction_id`)

```json
{
  "run_id": "S1_fixed_seed42_1797258000",
  "scenario": "S1",
  "control_mode": "fixed",
  "seed": 42,
  "sim_time": 120.0,
  "event_ts_ms": 1797258001234,
  "junction_id": "K1",
  "lane_id": "187029079#16_0",
  "approach": "main",
  "queue_length": 3,
  "waiting_time_s": 14.0,
  "mean_speed_mps": 4.82,
  "occupancy_pct": 27.38,
  "vehicle_count": 4,
  "active_plan": "PLAN_FIXED"
}
```
