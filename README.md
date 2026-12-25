# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Gerçek bir kentsel yol koridoru (Antalya / Alanya — 25 Metrelik Yol, 3 bağlantılı sinyalize kavşak) üzerinde çalışan **SUMO** mikroskobik trafik simülasyonundan saniye bazında akan şerit verilerini **Apache Kafka (KRaft)** ve **Apache Spark Structured Streaming** ile 10 saniyelik olay zamanı pencerelerinde analiz eden; makine öğrenmesi/pekiştirmeli öğrenme kullanmadan **eşik tabanlı (hysteresis + ardışık pencere + cooldown)** karar motoruyla trafik ışık planlarını **TraCI** üzerinden kapalı çevrim güncelleyen, tüm metrik ve gecikmeleri **ClickHouse**'ta saklayıp **Grafana**'da canlı izleyen Docker tabanlı büyük veri prototipidir.

> **Mimari Katman Ayrımı:** Spark yalnızca olay zamanı (`sim_time`) pencerelemesi ve metrik toplulaştırma (analiz) yapar; Spark içinde karar mantığı veya TraCI çağrısı yer almaz. Karar motoru (`decision_service/`) ve SUMO/TraCI köprüsü (`producer/`) birbirinden izole servisler olarak ortak Kafka sözleşmeleri (`configs/`) üzerinden haberleşir.

---

## Sistem Mimarisi ve 4-Topic Veri Akışı

![4-Topic Kapalı Çevrim Sistem Mimarisi](docs/figures/architecture_4topic.png)

Kapalı çevrim haberleşme **Apache Kafka 3.8.0 (KRaft)** üzerindeki 4 topic üzerinden yürütülür (`3` partition, mesaj anahtarı `junction_id` ∈ `{K1, K2, K3}`):

| # | Kafka Topic | Üreten | Tüketen | Alan | Amaç |
|---|---|---|---|---:|---|
| 1 | `traffic.raw.junction` | `producer` (TraCI) | `spark` | 15 | Saniyelik şerit metrikleri (`sim_time`, `event_ts_ms`, kuyruk, bekleme, hız, doluluk, aktif plan) |
| 2 | `traffic.metrics.windowed` | `spark` (`foreachBatch`) | `decision_service`, ClickHouse | 17 | 10 sn `sim_time` pencere özeti (`main_queue_sum`, `side_queue_sum`, `total_queue`, `spark_ts_ms`) |
| 3 | `traffic.control.commands` | `decision_service` | `producer` (Applier) | 10 | Eşik/hysteresis/cooldown sonrası üretilen sinyal planı değişim komutu (`decision_ts_ms`) |
| 4 | `traffic.control.decisions` | `producer` (Applier) | `decision_sink` → ClickHouse | 15 | `traci.trafficlight.setProgram()` sonrası gerçek uygulama zamanı ve `e2e_latency_ms` |

---

## Çalışma Alanı, Trafik Senaryoları ve Sinyal Planları

- **Gerçek Yol Ağı:** OpenStreetMap API v0.6 verisinden `netconvert` ile üretilen **Antalya / Alanya Merkez — 25 Metrelik Yol (Şevket Tokuş Caddesi)** koridoru (`sumo/network/corridor.net.xml`; `471` kenar, `199` düğüm, ardışık 3 sinyalize kavşak `K1 ↔ K2 ↔ K3`, toplam **`13` izlenen giriş şeridi**: `9 main` + `4 side`).
- **Trafik Senaryoları (`0–1200 sn`, `3` rastgele tohum: `42`, `100`, `2026`):**
  - **S1 — Normal Trafik:** Ana arter ve yan yollarda dengeli baz talep.
  - **S2 — Ana Yön Yoğunluğu:** `250–850 sn` aralığında ana koridorda (`main_WE_full: 720`, `main_EW_full: 780` araç/saat) zirve talep artışı.
  - **S3 — Bozulma Senaryosu:** `250–850 sn` aralığında yan yollardan yoğun katılım + `300–800 sn` aralığında `K2` doğu ana yaklaşımında tek şerit kapanması (`sumo/scenarios/S3_disruption.add.xml`).
- **Sinyal Planları (`sumo/network/tls_plans.add.xml`):** Tüm kavşaklarda aynı 4 fazlı yapı ve `6 sn` sarı güvenlik süresi korunarak `PLAN_LOW` (`54 sn`), `PLAN_MEDIUM` (`72 sn`), `PLAN_HIGH_MAIN` (`88 sn`), `PLAN_HIGH_SIDE` (`86 sn`) ve sabit zamanlı baz hat `PLAN_FIXED` (`90 sn`).

---

## Ön Gereksinimler

- **Docker Engine / Docker Desktop** (Docker Compose v2)
- En az **~6 GB kullanılabilir RAM** (8 servisin toplam bellek limiti ~5.2 GB; tipik canlı kullanım ~2.5 GB)
- **Opsiyonel (deney otomasyonu ve sistem metrikleri için):** Python `3.10+` (`experiments/run_experiments.py` ek paket gerektirmez)

---

## Hızlı Başlangıç (Tek Komutla Kurulum)

### 1. Depoyu Klonlayın ve Ortam Dosyasını Oluşturun

**Linux / macOS:**
```bash
git clone https://github.com/Okul-Projeleri-KOU/adaptif-trafik-sinyal-kontrol.git
cd adaptif-trafik-sinyal-kontrol
cp .env.example .env
```

**Windows (PowerShell):**
```powershell
git clone https://github.com/Okul-Projeleri-KOU/adaptif-trafik-sinyal-kontrol.git
cd adaptif-trafik-sinyal-kontrol
Copy-Item .env.example .env
```

### 2. Tüm Servisleri Başlatın
```bash
docker compose up -d --build
```

> **İlk Açılış Notu:** `spark` konteyneri ilk çalıştırmada Kafka bağlayıcısını (`spark-sql-kafka-0-10_2.12:3.5.3`) `spark-ivy` kalıcı volume'una indirir (~1–2 dk sürebilir). `producer` servisi `spark` sağlıklı (`healthy`) duruma geçene kadar otomatik bekler; sonraki başlatmalarda JAR'lar önbellekten hızla yüklenir.

### 3. Servis Durumunu ve Canlı Akışı Doğrulayın
```bash
# Tüm konteynerlerin durumunu gör
docker compose ps

# 4 Kafka topic'inin otomatik oluştuğunu doğrula
docker compose logs kafka-init

# SUMO simülasyonu ve adaptif plan geçişlerini canlı izle
docker compose logs -f producer
```

### 4. Sistemi Durdurma ve Sıfırlama
```bash
# Konteynerleri durdur (ClickHouse, Kafka ve Grafana verileri korunur)
docker compose down

# Tüm kalıcı verileri ve volume'ları temizleyerek sıfırdan başlamak için
docker compose down -v
```

---

## Servis Erişim Adresleri ve Canlı Grafana Paneli

| Servis | Adres | Kimlik Bilgisi / Not |
|---|---|---|
| **Grafana** | http://localhost:3000 | `admin` / `admin` *(otomatik provisioned)* |
| **ClickHouse HTTP** | http://localhost:8123 | `traffic` veritabanı (`GET /ping` → `Ok.`) |
| **ClickHouse Native** | `localhost:9000` | Grafana veri kaynağı bağlantısı |
| **Apache Kafka (Harici)** | `localhost:9094` | Docker iç ağında `kafka:9092` |

Grafana ilk açılışta hiçbir manuel ayar gerektirmeden **ClickHouse veri kaynağını** (`grafana/provisioning/datasources/clickhouse.yaml`) ve **5 bloklu canlı kontrol panelini** (`Dashboards → Trafik → Adaptif Trafik Sinyal Kontrol`) otomatik yükler:

1. **Kavşak Durumu:** `K1`, `K2`, `K3` anlık yoğunluk seviyesi (`LOW` / `MEDIUM` / `HIGH` renk kodlu)
2. **Aktif Sinyal Planı:** Kavşak başına güncel plan, seviye ve son değişim simülasyon zamanı
3. **Trafik Metrikleri (`$junction`):** Ana yol (`main`) vs yan yol (`side`) kuyruğu, ortalama bekleme süresi, hız ve doluluk zaman serileri
4. **Kontrol Değişiklikleri:** Sinyal planı geçişlerinin kronolojik tablosu (`prev_plan → new_plan`, tetikleme nedeni)
5. **Sistem Performansı:** Uçtan uca gecikme (`e2e_latency_ms`), yığılmış `Spark / Karar / TraCI` katman kırılımı ve işlenen `kayıt/sn`

Üst çubuktaki **`Kosum (run_id)`** ve **`Kavsak`** filtreleriyle farklı deney koşumları arasında geçiş yapılabilir.

---

## Parametrik ve Modüler Çalıştırma (Kod Değiştirmeden)

Tüm çalışma parametreleri `.env` ve salt okunur olarak konteynerlere (`/opt/configs:ro`) bağlanan `configs/*.yaml` dosyalarından okunur; senaryo, mod veya eşik değiştirmek için kod değişikliği ya da imaj derlemesi gerekmez.

### Temel `.env` Parametreleri

| Değişken | Varsayılan | Seçenekler / Açıklama |
|---|---|---|
| `SCENARIO` | `S2` | `S1` (Normal), `S2` (Ana Yön Yoğunluğu), `S3` (Yan Yol + Şerit Kapanması) |
| `CONTROL_MODE` | `adaptive` | `fixed` (Sabit Zamanlı `PLAN_FIXED`) veya `adaptive` (Eşik Tabanlı) |
| `SEED` | `42` | `42`, `100` veya `2026` |
| `SIM_DURATION_S` | `1200` | Simülasyon süresi (simülasyon saniyesi) |
| `SIM_STEP_DELAY_MS` | `100` | Adımlar arası bekleme (deney: `50–100 ms`, canlı demo: `300–500 ms`) |
| `SYNC_MODE` | `true` | `true`: deney tekrarlanabilirliği için her 10 sn pencere sınırında komut bekle; `false`: kesintisiz canlı demo |
| `RUN_ID` | *(otomatik)* | Boş bırakılırsa `{SCENARIO}_{CONTROL_MODE}_seed{SEED}_{ts}` üretilir |
| `SAVE_SUMO_OUTPUTS` | `false` | `true` yapıldığında `.tripinfo.xml`, `.summary.xml`, `.queue.xml` dosyalarını `sumo/outputs/` altına kaydeder |

### Yeni Senaryo veya Modla Tekil Koşum Başlatma
Ardışık koşumlarda Spark watermark'ının sıfırlanması için yeni koşum öncesi `spark` konteyneri yeniden oluşturulur:

```bash
# .env içinde SCENARIO / CONTROL_MODE / SEED güncellendikten sonra:
docker compose up -d --force-recreate --no-deps spark
docker compose up producer
```

### Eşik ve Kontrol Kurallarını Değiştirme (`configs/thresholds.yaml`)
`configs/thresholds.yaml` dosyasındaki `high_enter`, `high_exit`, `medium_enter`, `medium_exit`, `consecutive_windows_up/down` veya `cooldown_sim_s` değerleri güncellendikten sonra karar servisini yeniden başlatmak yeterlidir:

```bash
docker compose restart decision_service
```

---

## 18 Deney Koşumunu Yeniden Üretme ve Sistem Metrikleri

### 1. Tam Otomatik 18 Deney Koşucusu (`experiments/run_experiments.py`)
`3 senaryo × 2 mod × 3 seed = 18` koşumun tamamını her koşum öncesi Spark checkpoint sıfırlaması (`--force-recreate`, `--reset-checkpoint`, `TARGET_RUN_ID`), `SYNC_MODE=true` ve SUMO XML ayrıştırmasıyla yürütür; sonuçları `experiments/results/summary.csv` dosyasına ve ClickHouse `traffic.experiment_summary` tablosuna kaydeder. Ek Python kütüphanesi gerektirmez.

```bash
# Çalıştırmadan 18 koşum matrisini gör
python experiments/run_experiments.py --dry-run

# Tek koşumluk hızlı doğrulama (S2, adaptive, seed 42)
python experiments/run_experiments.py --build --scenarios S2 --modes adaptive --seeds 42

# 18 koşumun tamamını çalıştır (kaldığı yerden devam için --skip-existing)
python experiments/run_experiments.py --build --skip-existing
```

### 2. Sistem Metrikleri Raporu (`analysis/system_metrics.py`)
ClickHouse verilerinden belirli bir koşumun E2E gecikme dağılımını (`ort / p50 / p95 / maks`), `Spark / Karar / TraCI` kırılımını, pencere kapanma gecikmesini, throughput ve akış sürekliliğini raporlar:

```bash
pip install -r analysis/requirements.txt
python analysis/system_metrics.py --run-id S2_adaptive_seed42
```

---

## Deneysel Sonuç Özeti (18 Koşum, `n = 3` Seed)

Sabit zamanlı ve adaptif kontrolün 3 tohum (`42, 100, 2026`) üzerinden `ort. ± std` ve yön-duyarlı `% iyileşme` (pozitif değer = adaptif lehine iyileşme) özet sonuçları:

| Senaryo | Metrik | Sabit Zamanlı (Ort. ± Std) | Adaptif (Ort. ± Std) | İyileşme (%) |
|---|---|---:|---:|---:|
| **S1 — Normal** | Ort. Bekleme Süresi (sn) | `29.70 ± 0.99` | `29.72 ± 0.96` | `-0.07%` |
| | Ort. Kuyruk (araç) | `1.63 ± 0.08` | `1.62 ± 0.07` | `+0.39%` |
| | Throughput (araç/saat) | `577.0 ± 45.5` | `578.0 ± 45.8` | `+0.17%` |
| **S2 — Ana Yön Yoğunluğu** | Ort. Bekleme Süresi (sn) | `56.17 ± 5.20` | **`34.64 ± 2.09`** | **`+38.33%`** |
| | Ort. Kuyruk (araç) | `5.43 ± 0.33` | **`3.70 ± 0.28`** | **`+31.94%`** |
| | Ort. Seyahat Süresi (sn) | `183.71 ± 9.76` | **`160.08 ± 6.79`** | **`+12.86%`** |
| | Ort. Hız (m/sn) | `8.77 ± 0.30` | **`9.75 ± 0.27`** | **`+11.16%`** |
| | Ort. Duruş Sayısı | `1.99 ± 0.17` | **`1.70 ± 0.15`** | **`+14.80%`** |
| **S3 — Yan Yol + Şerit Kapanması** | Ort. Kuyruk (araç) | `4.35 ± 0.50` | **`4.15 ± 0.44`** | **`+4.59%`** |
| | Throughput (araç/saat) | `1433.0 ± 57.7` | **`1448.0 ± 66.1`** | **`+1.05%`** |
| | Ort. Bekleme Süresi (sn) | `31.19 ± 2.35` | `31.93 ± 3.20` | `-2.36%` |

- **Güvenilirlik ve Sistem Performansı:** Tüm 18 koşum **`0` teleport, `0` çarpışma** ve **`%99.17`** (`357 / 360` pencere) akış sürekliliği ile tamamlanmıştır.
- **Gecikme Kırılımı (`69` adaptif karar):** Uçtan uca ortalama gecikme **`4163.0 ms`** (`p50: 4218.0 ms`, `p95: 4786.0 ms`) olup bunun **`4037.0 ms`**'i (`%97.0`) 5 sn'lik Spark watermark pencere kapanma beklemesidir; pencere kapandıktan sonra **Karar Servisi (`40.1 ms`) + TraCI Uygulama (`85.9 ms`) = `126.0 ms`** içinde sinyal planı güncellenmektedir.

Tüm 18 koşumun ham sonuçları [experiments/results/summary.csv](experiments/results/summary.csv), tam istatistik tabloları [analysis/outputs/tables/traffic_comparison.md](analysis/outputs/tables/traffic_comparison.md), 300 DPI grafikler [analysis/outputs/figures/](analysis/outputs/figures/) ve birleştirilmiş final proje raporu [docs/final_report.pdf](docs/final_report.pdf) dosyasında yer almaktadır.

---

## Servis Mimarisi, Bellek Bütçesi ve Teknoloji Sürümleri

### Docker Compose Servisleri (`traffic-net`)

| Servis | İmaj / Taban | Bellek Limiti | Port | Görev |
|---|---|---:|---|---|
| `kafka` | `apache/kafka:3.8.0` | `1024m` | `9094` | KRaft mesaj aracısı (Zookeeper yok) |
| `kafka-init` | `apache/kafka:3.8.0` | `128m` | — | 4 topic'i otomatik oluşturur ve sonlanır |
| `clickhouse` | `clickhouse/clickhouse-server:24.8` | `1024m` | `8123`, `9000` | 4 `MergeTree` tablosu (`01_schema.sql`) |
| `spark` | `apache/spark:3.5.3-python3` | `1536m` | — | 10 sn `sim_time` pencereleme (`driver-memory=1g`) |
| `decision_service` | `python:3.11-slim` | `256m` | — | Eşik, hysteresis, cooldown karar motoru |
| `decision_sink` | `python:3.12-slim` | `256m` | — | `traffic.control.decisions` → ClickHouse yazıcısı |
| `grafana` | `grafana/grafana:11.2.0` | `384m` | `3000` | Otomatik kurulan 5 bloklu canlı dashboard |
| `producer` | `python:3.11-slim` + SUMO `1.29.0` | `512m` | — | Headless SUMO, TraCI Producer ve komut uygulayıcı |
| `mock_producer` *(profil: `mock`)* | `python:3.12-slim` | `128m` | — | Opsiyonel sentetik test veri üreticisi |

### Başlıca Üçüncü Taraf Bileşen Sürümleri
- **Harita & Simülasyon:** OpenStreetMap API v0.6, Eclipse SUMO `1.29.0` (`eclipse-sumo==1.29.0`, `sumo-data==1.29.0`, `traci==1.29.0`, `sumolib==1.29.0`)
- **Büyük Veri & İzleme:** Apache Kafka `3.8.0` (KRaft), Apache Spark `3.5.3` (`spark-sql-kafka-0-10_2.12:3.5.3`), ClickHouse `24.8`, Grafana `11.2.0` (`grafana-clickhouse-datasource`)
- **Python Kütüphaneleri:** `confluent-kafka==2.5.3`, `clickhouse-connect==0.8.18`, `PyYAML==6.0.2`, `python-dotenv==1.0.1`

---

## Testler ve Doğrulama

```bash
# Deney XML ayrıştırıcı ve matris testleri (host üzerinde, harici bağımlılık yok — 7 test)
python -m unittest experiments/test_xml_parser.py -v

# Karar servisi birim testleri (konteyner içinde — 8 test)
docker exec decision_service python -m unittest decision_service/test_decision_service.py -v

# Opsiyonel mock veri ile ClickHouse + Grafana hattını hızlı test etme
docker compose --profile mock run --rm mock_producer --decisions
```

Yerel `.venv` içinde ilgili `requirements.txt` dosyaları kurulduğunda `sumo/network/test_signal_plans.py` (`5` test), `producer/test_producer.py` (`14` test) ve `spark_streaming/test_spark_streaming.py` birim testleri de doğrudan çalıştırılabilir.

---

## Proje Klasör Yapısı

| Klasör | İçerik ve Dokümantasyon |
|---|---|
| `configs/` | Ortak sözleşmeler: `topics.yaml`, `schemas.json`, `thresholds.yaml` |
| `sumo/` | Alanya yol ağı (`corridor.net.xml`, `lane_map.json`), 4+1 sinyal planı (`tls_plans.add.xml`), S1/S2/S3 × 3 seed senaryoları |
| `producer/` | SUMO TraCI + Kafka Producer ve komut uygulayıcı ([producer/README.md](producer/README.md)) |
| `spark_streaming/` | PySpark `sim_time` 10 sn pencereleme ve çift sink ([spark_streaming/README.md](spark_streaming/README.md)) |
| `decision_service/` | Eşik/hysteresis/cooldown karar servisi ([decision_service/README.md](decision_service/README.md)) |
| `clickhouse/` | Otomatik şema (`init/01_schema.sql`) ve `decision_sink` servisi |
| `grafana/` | ClickHouse datasource ve 5 bloklu dashboard provisioning dosyaları |
| `infra/` | Kafka topic oluşturucu (`kafka/create-topics.sh`) ve test amaçlı `mock_producer` |
| `experiments/` | 18 deney koşucusu, SUMO XML ayrıştırıcı ve `results/summary.csv` ([experiments/README.md](experiments/README.md)) |
| `analysis/` | Sistem metrikleri betiği (`system_metrics.py`) ve karşılaştırmalı tablo/grafik çıktıları (`outputs/`) |
| `docs/` | Birleştirilmiş final proje raporu ([final_report.pdf](docs/final_report.pdf), [final_report.md](docs/final_report.md)), rapor bölümleri ([report_part_k1.md](docs/report_part_k1.md), [report_part_k2.md](docs/report_part_k2.md)) ve diyagram/ekran görüntüleri (`figures/`) |

---

## Sorun Giderme

- **Spark ilk açılışta `starting` durumunda uzun bekliyorsa:** İlk çalıştırmada Maven/Ivy üzerinden `spark-sql-kafka` JAR paketleri indirilir. İlerlemeyi `docker compose logs -f spark` ile izleyebilirsiniz; indirme tamamlanınca `spark` otomatik `healthy` olur ve `producer` başlar.
- **Grafana panelleri eski bir koşumda boş görünüyorsa:** Sağ üstteki zaman aralığı varsayılan olarak son 30 dakikayı (`Last 30 minutes`) gösterir. Daha önce tamamlanmış bir koşumu seçtiğinizde zaman aralığını ilgili koşum saatine genişletin (ör. `Last 24 hours` veya `Last 7 days`).
- **Sıfırdan temiz kurulum testi:** Tüm veritabanı ve Kafka verilerini temizleyip sistemi sıfırdan kurmak için:
  ```bash
  docker compose down -v
  docker compose up -d --build
  ```
