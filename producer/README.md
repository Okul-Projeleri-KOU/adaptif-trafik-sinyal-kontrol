# SUMO TraCI + Kafka Producer & Komut Uygulayıcı

Bu modül, seçilen SUMO trafik senaryosunu (`S1`, `S2`, `S3`) ve tohumu (`42`, `100`, `2026`) TraCI üzerinden adım adım çalıştırarak:

1. `K1`, `K2`, `K3` kavşaklarındaki 13 giriş şeridinden (`9 main`, `4 side`) gerçek zamanlı trafik metriklerini toplar ve `traffic.raw.junction` topic'ine (`key = junction_id`) yayınlar.
2. `CONTROL_MODE=adaptive` modunda `traffic.control.commands` topic'ini dinler, yalnızca aktif `run_id` ile eşleşen komutları `traci.trafficlight.setProgram()` ile uygular ve gerçek `applied_ts_ms` / `e2e_latency_ms` ile `traffic.control.decisions` topic'ine (`key = junction_id`) yayınlar.
3. `SYNC_MODE=true` (deney modu) aktifken her 10 sn pencere sınırında ham verileri Kafka'ya flush edip `command_wait_ms` üst sınırına kadar komut bekler; `CONTROL_MODE=fixed` modunda komut dinleyici kapalı kalır ve simülasyon baştan sona `PLAN_FIXED` ile çalışır.

## Dosya Yapısı

- `traci_producer.py` — Ana TraCI adım döngüsü, Kafka raw yayıncısı, adaptive/SYNC_MODE kontrol döngüsü
- `command_applier.py` — `traffic.control.commands` tüketicisi, TraCI `setProgram()` uygulayıcı ve `traffic.control.decisions` yayıncısı
- `schema_validator.py` — `traffic.raw.junction`, `traffic.control.commands` ve `traffic.control.decisions` şema doğrulayıcı
- `test_producer.py` — Şema, ortam değişkeni önceliği, `SYNC_MODE`, `run_id` izolasyonu ve gerçek SUMO kapalı çevrim testleri

## Bağımlılıklar

```bash
.venv/bin/pip install -r producer/requirements.txt
```

## Çalıştırma Komutları

### 1. Dry-Run Modu (Kafka olmadan şema doğrulaması ve örnek çıktı)
```bash
.venv/bin/python producer/traci_producer.py --scenario S1 --seed 42 --mode fixed --max-steps 1200 --dry-run
```

### 2. Canlı Docker Kafka — Sabit Zamanlı (`fixed`)
```bash
.venv/bin/python producer/traci_producer.py \
  --scenario S2 \
  --seed 42 \
  --mode fixed \
  --kafka-bootstrap localhost:9094 \
  --max-steps 1200
```

### 3. Canlı Docker Kafka — Adaptif Kapalı Çevrim (`adaptive` + `SYNC_MODE`)
```bash
.venv/bin/python producer/traci_producer.py \
  --scenario S2 \
  --seed 42 \
  --mode adaptive \
  --sync-mode \
  --command-wait-ms 2000 \
  --kafka-bootstrap localhost:9094 \
  --max-steps 1200
```

*(Canlı demo / asenkron akış için `--no-sync-mode` kullanılabilir.)*

### 4. Doğrulama Testleri
```bash
.venv/bin/python -m unittest producer/test_producer.py -v
```

## Önemli Parametreler ve Ortam Değişkenleri

Öncelik sırası tüm ayarlarda **`CLI argümanı > .env / ortam değişkeni > configs/thresholds.yaml / varsayılan`** şeklindedir.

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
| `--sync-mode` / `--no-sync-mode` | `SYNC_MODE` | `thresholds.yaml` (`true`) | Adaptive modda 10 sn pencere sınırı komut bekleme modu |
| `--command-wait-ms` | `COMMAND_WAIT_MS` | `thresholds.yaml` (`2000`) | `SYNC_MODE` pencere sınırı bekleme üst sınırı (ms) |
| `--config-dir` | `CONFIG_DIR` | `/opt/configs` veya `./configs` | `topics.yaml`, `schemas.json`, `thresholds.yaml` dizini |
| `--dry-run` | — | Kapalı | Kafka'ya bağlanmadan şema doğrulaması yapar (bekleme bloklamaz) |
| `--save-sumo-outputs` / `--no-save-sumo-outputs` | `SAVE_SUMO_OUTPUTS` | `false` | `tripinfo`, `summary` ve `queue` XML çıktılarını kaydeder |
| `--outputs-dir` | `SUMO_OUTPUTS_DIR` | `sumo/outputs` | SUMO XML çıktılarının yazılacağı klasör (yoksa oluşturulur) |

## Örnek `traffic.control.decisions` Mesajı (Key: `junction_id`)

```json
{
  "run_id": "S2_adaptive_seed42",
  "scenario": "S2",
  "control_mode": "adaptive",
  "seed": 42,
  "junction_id": "K1",
  "applied_sim_time": 340.0,
  "density_level": "HIGH",
  "prev_plan": "PLAN_MEDIUM",
  "new_plan": "PLAN_HIGH_MAIN",
  "reason": "3_consecutive_windows_high_main",
  "max_event_ts_ms": 1797600000100,
  "spark_ts_ms": 1797600000350,
  "decision_ts_ms": 1797600000380,
  "applied_ts_ms": 1797600000410,
  "e2e_latency_ms": 310
}
```
