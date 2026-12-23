# Proje Raporu — Bölüm B: Sistem Mimarisi, Büyük Veri Altyapısı, Sistem Performansı ve Tartışma

**Proje:** Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

> Bu doküman, [Bölüm A](report_part_k1.md) (Bölüm 1–7) ile bütünleşik olacak şekilde Bölüm 8–13 olarak yapılandırılmıştır.

---

## 8. Yazılım Mimarisi ve 4-Topic Veri Akışı

### 8.1. Genel Kapalı Çevrim Mimari Diyagramı
Sistem, trafik simülasyonu, gerçek zamanlı akış analizi, eşik tabanlı karar verme, zaman serisi depolama ve canlı izleme görevlerini birbirinden izole edilmiş **8 Docker Compose servisi** üzerinden yürütür. Katmanlar arası tüm haberleşme **Apache Kafka (KRaft)** üzerindeki **4 adet şema-doğrulamalı topic** aracılığıyla gerçekleştirilir.

![4-Topic Kapalı Çevrim Sistem Mimarisi ve Veri Akışı](figures/architecture_4topic.png)

Kapalı çevrim veri akışı adım adım şu sırayı izler:

```mermaid
flowchart LR
    SUMO["SUMO 1.29.0 + TraCI Producer"] -->|"1. Ham şerit verisi (1 sn)"| T1["Topic 1: traffic.raw.junction"]
    T1 -->|"2. Olay zamanlı akış"| SPARK["Spark Structured Streaming (10 sn pencere)"]
    SPARK -->|"3a. Pencere metrikleri"| T2["Topic 2: traffic.metrics.windowed"]
    SPARK -->|"3b. foreachBatch HTTP 8123"| CH["ClickHouse 24.8"]
    T2 -->|"4. Eşik + Hysteresis + Cooldown"| DEC["Karar Servisi (decision_service)"]
    DEC -->|"5. Plan değişim komutu"| T3["Topic 3: traffic.control.commands"]
    T3 -->|"6. Komut yoklama (SYNC/ASYNC)"| APP["TraCI Komut Uygulayıcı"]
    APP -->|"7. setProgram()"| SUMO
    APP -->|"8. Gerçek uygulama + E2E"| T4["Topic 4: traffic.control.decisions"]
    T4 -->|"9. Batch HTTP insert"| SINK["Decision Sink"]
    SINK --> CH
    CH -->|"Native :9000"| GRAF["Grafana 11.2.0 (5 Blok)"]
```

### 8.2. Zorunlu Katman Ayrımı ve 4-Topic Sözleşmesi (`configs/`)
Proje isterleri doğrultusunda **Spark yalnızca analiz katmanıdır**; `spark_streaming/` paketi içinde hiçbir eşik karar kuralı, plan adı veya `traci.trafficlight.setProgram()` çağrısı bulunmaz. Karar mantığı `decision_service/` servisinde, SUMO geri besleme uygulaması ise `producer/command_applier.py` modülünde tutulur.

Tüm servisler ortak `configs/topics.yaml` ve `configs/schemas.json` sözleşmelerine uyar:

| # | Kafka Topic | Üreten | Tüketen | Partition / Key | Alan Sayısı | Taşınan Zaman Damgaları |
|---|---|---|---|---|---:|---|
| 1 | `traffic.raw.junction` | `producer` (TraCI) | `spark` | `3` / `junction_id` | 15 | `sim_time`, `event_ts_ms` |
| 2 | `traffic.metrics.windowed` | `spark` (`foreachBatch`) | `decision_service`, ClickHouse | `3` / `junction_id` | 17 | `window_start_sim_s`, `window_end_sim_s`, `max_event_ts_ms`, `spark_ts_ms` |
| 3 | `traffic.control.commands` | `decision_service` | `producer` (Applier) | `3` / `junction_id` | 10 | `sim_time_trigger`, `max_event_ts_ms`, `spark_ts_ms`, `decision_ts_ms` |
| 4 | `traffic.control.decisions` | `producer` (Applier) | `decision_sink` → ClickHouse | `3` / `junction_id` | 15 | `applied_sim_time`, `max_event_ts_ms`, `spark_ts_ms`, `decision_ts_ms`, `applied_ts_ms`, `e2e_latency_ms` |

Tüm topic'lerde mesaj anahtarının `junction_id` (`K1`, `K2`, `K3`) ve partition sayısının `3` seçilmesi sayesinde her kavşağın olayları aynı partition içinde kesin zaman sırasıyla iletilir.

---

## 9. Büyük Veri Altyapısı Tasarımı (Kafka, Spark, ClickHouse, Grafana)

### 9.1. Apache Kafka 3.8.0 (KRaft) ve Otomatik Topic Başlatma
Geleneksel Zookeeper ek bellek maliyetini ortadan kaldırmak için Kafka **KRaft (broker + controller tek düğüm)** kipinde yapılandırılmıştır (`apache/kafka:3.8.0`, JVM heap `-Xms512m -Xmx512m`, konteyner limiti `1024m`). İki ayrı dinleyici tanımlıdır:
- **Docker iç ağı (`INTERNAL://kafka:9092`):** Konteynerler arası yüksek hızlı haberleşme.
- **Host erişimi (`EXTERNAL://localhost:9094`):** Yerel geliştirme, birim testleri ve canlı izleme araçları için.

Tek seferlik çalışan `kafka-init` servisi (`128m`), `kafka` sağlıklı (`healthy`) duruma geçtikten hemen sonra `infra/kafka/create-topics.sh` betiğiyle 4 topic'i (`--if-not-exists`, 3 partition, replication factor 1) otomatik oluşturup sonlanır.

### 9.2. Spark Structured Streaming: `sim_time` Pencereleme ve v3.0 Watermark Sıfırlama
`spark_streaming/` katmanı (`apache/spark:3.5.3-python3`, `--driver-memory 1g`, `shuffle.partitions=3`) ham şerit akışını duvar saati yerine **SUMO simülasyon zamanı (`sim_time`)** üzerinden UTC olay zamanına dönüştürerek işler:

- **Pencere ve Watermark:** `10 sn` tumbling pencere, `5 sn` watermark, `1 sn` micro-batch trigger (`outputMode="append"`).
- **Yaklaşım bazlı toplulaştırma:** Her `(run_id, junction_id, pencere)` için `lane_map.json`'daki şerit sayıları kullanılarak saniye başına ortalama `main_queue_sum`, `side_queue_sum`, `total_queue`, `max_lane_queue`, `avg_waiting_s`, `avg_speed_mps`, `avg_occupancy_pct`, `record_count` ve `max_event_ts_ms` tek satırda üretilir.
- **Hafif çift yazıcı (`foreachBatch`):** Ağır JDBC sürücü JAR'ları yerine `DualBatchWriter` içinde önce `confluent-kafka` ile `traffic.metrics.windowed` topic'ine, ardından `clickhouse-connect` (HTTP `8123`) ile doğrudan `traffic.junction_metrics` tablosuna yazılır.
- **v3.0 Watermark Sıfırlama Kuralı:** Ardışık deney koşumlarının her birinde `sim_time` yeniden `0`'dan başlar. Spark checkpoint korunursa önceki koşumdan kalan watermark (ör. `1195 sn`) geriye gitmeyeceği için yeni koşumun tüm olayları "geç veri" sayılıp düşürülür. Bu riski tamamen ortadan kaldırmak için iki katmanlı güvence uygulanmıştır:
  1. Her deney koşumu öncesinde `spark` konteyneri `--force-recreate` ile temiz checkpoint dizini ve `--reset-checkpoint` bayrağıyla yeniden başlatılır.
  2. Koşumun `run_id` değeri `TARGET_RUN_ID` ortam değişkeni olarak Spark'a verilir; yalnızca aktif koşumun olayları işlenir.

### 9.3. ClickHouse 24.8 Zaman Serisi Şeması ve `decision_sink`
ClickHouse (`clickhouse/clickhouse-server:24.8`, `1024m`) ilk açılışta `clickhouse/init/01_schema.sql` dosyasını otomatik çalıştırarak `traffic` veritabanında 4 adet `MergeTree` tablosu oluşturur:

| Tablo | Sıralama Anahtarı (`ORDER BY`) | Yazan Bileşen | Amaç ve Türetilmiş (`MATERIALIZED`) Kolonlar |
|---|---|---|---|
| `traffic.junction_metrics` | `(run_id, junction_id, window_start_sim_s)` | Spark (`foreachBatch`) | 10 sn kavşak metrikleri; Grafana zaman ekseni için `ts = fromUnixTimestamp64Milli(spark_ts_ms)` |
| `traffic.signal_changes` | `(run_id, junction_id, applied_sim_time)` | `decision_sink` | Plan değişim tarihçesi (`prev_plan → new_plan`, `density_level`, `reason`, `ts`) |
| `traffic.system_latency` | `(run_id, junction_id, applied_sim_time)` | `decision_sink` | 4 zaman damgası + otomatik hesaplanan katman gecikmeleri: `spark_ms`, `decision_ms`, `traci_ms`, `ts` |
| `traffic.experiment_summary` | `(scenario, control_mode, seed)` | `run_experiments.py` | 18 deneyin SUMO XML özet metrikleri (12 kolon) |

`clickhouse/decision_sink/sink.py` (`python:3.12-slim`, `256m`) servisi `traffic.control.decisions` topic'ini dinler, kayıtları küçük toplu paketler (`SINK_BATCH_SIZE=100` veya `1.0 sn` zaman aşımı) halinde `signal_changes` ve `system_latency` tablolarına yazar ve **Kafka offset'ini yalnızca ClickHouse yazımı başarıyla tamamlandıktan sonra manuel commit eder** (*at-least-once* güvenilirliği).

### 9.4. Grafana 11.2.0 Otomatik Provisioning ve 5 Bloklu Canlı Panel
Grafana (`grafana/grafana:11.2.0`, `384m`, `http://localhost:3000`) başka bir bilgisayarda `docker compose up --build` ile ayağa kalktığında manuel hiçbir ayar gerektirmeden hazır açılır:
- **Veri kaynağı (`grafana/provisioning/datasources/clickhouse.yaml`):** `grafana-clickhouse-datasource` eklentisi native port `9000` üzerinden `traffic` veritabanına (`uid: clickhouse-traffic`) otomatik bağlanır.
- **Dashboard (`grafana/provisioning/dashboards/traffic.json`):** Üstte dinamik `$run_id` ve `$junction` (`K1`/`K2`/`K3`) filtreleri, 5 sn otomatik yenileme ve 5 ana blok içerir:
  1. **Kavşak Durumu:** K1, K2 ve K3 için renk kodlu anlık yoğunluk kartları (`LOW`: yeşil, `MEDIUM`: sarı, `HIGH`: kırmızı).
  2. **Aktif Sinyal Planı:** Her kavşak için güncel aktif plan, yoğunluk seviyesi ve son değişim simülasyon zamanı tablosu.
  3. **Trafik Metrikleri:** Seçili kavşak için `main` vs `side` kuyruk, ortalama bekleme süresi (sn), ortalama hız (m/sn) ve doluluk (%) zaman serileri.
  4. **Kontrol Değişiklikleri:** Tüm plan geçişlerinin simülasyon zamanı, önceki/yeni plan ve tetikleme nedeni zaman çizelgesi tablosu.
  5. **Sistem Performansı:** Uçtan uca gecikme (ms), yığılmış Spark / Karar / TraCI gecikme kırılımı ve işlenen kayıt/sn akış hızı.

Aşağıda `S2_adaptive_seed42` koşumu ve `K3` kavşağı seçiliyken canlı Grafana panelinden (`http://localhost:3000`) alınan iki ekran görüntüsü yer almaktadır:

![Canlı Grafana Paneli — Blok 1–3: Kavşak Durumu, Aktif Plan ve Kuyruk/Bekleme](figures/grafana_dashboard_top.png)

![Canlı Grafana Paneli — Blok 4–5: Sinyal Planı Değişiklikleri ve Sistem Performansı](figures/grafana_dashboard_bottom.png)

---

## 10. Docker Compose Orkestrasyonu, Bellek Bütçesi ve Modülerlik

### 10.1. Servis Orkestrasyonu, Başlatma Sırası ve Bellek Ölçümü
Tüm sistem tek `docker-compose.yml` dosyasında ortak `traffic-net` köprü ağı altında tanımlıdır. Özellikle `spark` servisi için özel bir sağlık kontrolü (`pgrep -f streaming_job.py && find /tmp/spark-checkpoints -name metadata`) tanımlanmıştır; böylece `startingOffsets=latest` ile okuyan Spark gerçekten Kafka'ya abone olup checkpoint oluşturmadan `producer` başlatılmaz ve ilk pencerelerde veri kaybı önlenir.

18 deney koşumu sırasında `docker stats --no-stream` ile ölçülen gerçek canlı bellek kullanımı, planlanan ~5.2 GB üst sınırının oldukça altında kalmıştır:

| Servis | İmaj / Taban | Bellek Limiti | Ölçülen Canlı RAM | Portlar | Başlatma Koşulu (`depends_on`) |
|---|---|---:|---:|---|---|
| `kafka` | `apache/kafka:3.8.0` | `1024m` | `653 MiB` (%63.8) | `9094` | Sağlık kontrolü: `kafka-topics.sh --list` |
| `kafka-init` | `apache/kafka:3.8.0` | `128m` | *(tek seferlik)* | — | `kafka: service_healthy` |
| `clickhouse` | `clickhouse/clickhouse-server:24.8` | `1024m` | `650 MiB` (%63.4) | `8123`, `9000` | Sağlık kontrolü: `HTTP /ping == Ok` |
| `spark` | `apache/spark:3.5.3-python3` | `1536m` | `1042 MiB` (%69.5) | — | `kafka-init: completed`, `clickhouse: healthy` |
| `decision_service` | `python:3.11-slim` | `256m` | `13 MiB` (%5.2) | — | `kafka-init: completed` |
| `decision_sink` | `python:3.12-slim` | `256m` | `24 MiB` (%9.4) | — | `kafka-init: completed`, `clickhouse: healthy` |
| `grafana` | `grafana/grafana:11.2.0` | `384m` | `81 MiB` (%21.2) | `3000` | `clickhouse: healthy` |
| `producer` | `python:3.11-slim` + SUMO `1.29.0` | `512m` | *(koşum süresince)* | — | `spark: healthy`, `decision_service/sink: started` |
| **Toplam (8 servis)** | — | **~5.2 GB** | **~2.46 GB** *(6 sürekli servis)* | — | Test profili: `mock_producer` (`128m`, `profiles: [mock]`) |

*(Not: Spark Kafka bağlayıcı JAR'ları `spark-ivy` adlı kalıcı Docker volume'unda önbelleklendiği için ilk kurulumdan sonraki yeniden başlatmalarda tekrar indirilmez.)*

### 10.2. Parametrik ve Modüler Tasarım
Servislerin hiçbiri sabit kodlanmış eşik, topic adı veya senaryo içermez:
- Host üzerindeki `./configs/` dizini `spark`, `decision_service`, `decision_sink` ve `producer` konteynerlerine salt okunur (`/opt/configs:ro`, `CONFIG_DIR=/opt/configs`) bağlanır.
- Senaryo (`SCENARIO`), kontrol modu (`CONTROL_MODE`), tohum (`SEED`), süre (`SIM_DURATION_S`), simülasyon hızı (`SIM_STEP_DELAY_MS`), senkron/asenkron kip (`SYNC_MODE`) ve XML kayıt ayarları (`SAVE_SUMO_OUTPUTS`, `SUMO_OUTPUTS_DIR`) yalnızca `.env` / ortam değişkenleriyle değiştirilir; kod değişikliği veya imaj yeniden derlemesi gerekmez.

### 10.3. Tam Araç ve Üçüncü Taraf Kütüphane Sürümleri (Bölüm A Tamamlayıcı)
Bölüm A Bölüm 3.2'de listelenen simülasyon ve çekirdek servis sürümlerine ek olarak altyapı, sink ve istatistiksel analiz katmanında kullanılan sürümler:

| Bileşen / Paket | Sürüm | Kullanım Yeri |
|---|---|---|
| Docker Engine / Compose | `29.5.2` / Compose `v2` | Tüm 8 servisin konteyner orkestrasyonu |
| Python (`decision_sink`, `mock_producer`) | `3.12-slim` | ClickHouse karar/gecikme yazıcısı ve test üreticisi |
| `grafana-clickhouse-datasource` | Grafana `11.2.0` eklentisi | Grafana ↔ ClickHouse Native (`9000`) entegrasyonu |
| `pandas` / `numpy` | `3.1.2` / `2.5.5` | 3-seed `ort. ± std` ve yön-duyarlı `% iyileşme` hesaplamaları |
| `matplotlib` | `3.11.2` | 300 DPI karşılaştırmalı grafikler ve mimari diyagram |
| `experiments/` (koşucu & XML ayrıştırıcı) | Python stdlib (`urllib`, `ElementTree`, `csv`) | Harici bağımlılıksız 18 deney otomasyonu ve ClickHouse HTTP yazımı |

---

## 11. Deney Protokolü, Otomasyon ve SUMO XML Ayrıştırma

### 11.1. 18 Koşumluk Otomatik Deney Protokolü (`experiments/run_experiments.py`)
Adil ve tekrarlanabilir deneysel değerlendirme için `experiments/run_experiments.py` betiği `3 senaryo (S1, S2, S3) × 2 kontrol modu (fixed, adaptive) × 3 tohum (42, 100, 2026) = 18` koşumu sırayla ve tam otomatik yürütmüştür:

1. **Çekirdek kontrol:** `kafka`, `kafka-init`, `clickhouse`, `decision_service`, `decision_sink`, `grafana` servislerinin sağlıklı olduğu doğrulanır.
2. **İzolasyon ve v3.0 Spark sıfırlama:** Her koşum (`run_id = {SENARYO}_{MOD}_seed{SEED}`) öncesinde aynı `run_id`'ye ait olası eski ClickHouse satırları temizlenir, `spark` konteyneri yeni `TARGET_RUN_ID` ile `--force-recreate` (`--reset-checkpoint`) başlatılır, `decision_service` bellek içi durumu sıfırlanır ve `spark` `healthy` olana dek beklenir.
3. **Koşum yürütme:** `producer` konteyneri `SIM_DURATION_S=1200`, `SIM_STEP_DELAY_MS=50`, `SYNC_MODE=true` ve `SAVE_SUMO_OUTPUTS=true` ile çalıştırılır. Koşum bitiminde Spark'ın son 1 sn micro-batch'ini ve `decision_sink`'in son paketini ClickHouse'a yazması için `6 sn` boşaltma beklemesi uygulanır.
4. **SUMO XML ayrıştırma ve kayıt (`experiments/sumo_xml_parser.py`):**
   - `.tripinfo.xml`: tamamlanan araç sayısı, ortalama bekleme (`waitingTime`), ortalama seyahat (`duration`), throughput (`tamamlanan × 3`), ortalama hız (`routeLength / duration`) ve ortalama duruş (`waitingCount`).
   - `.queue.xml`: yalnızca `lane_map.json` içindeki **13 izlenen giriş şeridi** filtrelenerek kavşak başına ortalama/maksimum kuyruk uzunluğu (`queueing_length / 7.0 m`, binek araç `4.5 m + 2.5 m minGap`).
   - `.summary.xml`: `teleports` ve `collisions` sıfır-hata doğrulaması.
   - Çıktılar artımlı olarak `experiments/results/summary.csv` dosyasına ve ClickHouse `traffic.experiment_summary` tablosuna yazılır (`7/7` birim testi geçti).

### 11.2. Deney Modu (`SYNC_MODE=true`) ve Canlı Demo Modu (`SYNC_MODE=false`) Ayrımı
- **Deney modu (`SYNC_MODE=true` — 18 koşumun tamamında kullanıldı):** `adaptive` koşumlarda `producer`, her 10 sn pencere sınırında ham olayları Kafka'ya `flush` edip `command_wait_ms=2000 ms` üst sınırına kadar kontrol komutu bekler. Bu sayede bir kararın hangi simülasyon saniyesinde uygulanacağı anlık sistem yükünden bağımsız ve deterministik olur. Bu bekleme nedeniyle `fixed` koşumlar ~`69 sn`, `adaptive` koşumlar ise ~`306 sn` duvar saatinde (18 koşum toplam `55 dk 59 sn`) tamamlanmıştır.
- **Canlı demo modu (`SYNC_MODE=false`):** Sunum ve canlı izleme sırasında pencere sınırında bloklayıcı bekleme yapılmaz; simülasyon `SIM_STEP_DELAY_MS=300–500 ms` ile kesintisiz akar ve gelen komutlar asenkron olarak bir sonraki adımda uygulanır.

---

## 12. Sistem Performansı ve Karşılaştırmalı Grafik Sonuçları

### 12.1. Uçtan Uca Gecikme, Katman Kırılımı ve Pencere Kapanma Gecikmesi
ClickHouse `traffic.system_latency` ve `traffic.junction_metrics` tablolarından elde edilen 18 koşum ve **69 adaptif plan değişikliğinin** toplu gecikme sonuçları aşağıdadır:

| Sistem Metriği | Ölçülen Değer | Formül / Açıklama |
|---|---:|---|
| Toplam Koşum / Toplam Adaptif Karar | `18` koşum / `69` karar | `0` teleport, `0` çarpışma |
| Uçtan Uca Gecikme — Ort. / p50 / p95 / Maks. | `4163.0` / `4218.0` / `4786.0` / `5271` ms | `applied_ts_ms − max_event_ts_ms` |
| ↳ Spark + Pencere Kapanma (5 sn Watermark dahil) | `4037.0 ms` (%97.0) | `spark_ts_ms − max_event_ts_ms` |
| ↳ Karar Servisi (`decision_service`) | `40.1 ms` (%1.0) | `decision_ts_ms − spark_ts_ms` |
| ↳ TraCI Uygulama (`command_applier` + `setProgram`) | `85.9 ms` (%2.1) | `applied_ts_ms − decision_ts_ms` |
| ↳ **Pencere Sonrası Aktif Kontrol (Karar + TraCI)** | **`126.0 ms` (%3.0)** | Watermark beklemesi hariç gerçek zamanlı tepki süresi |

Pencere kapanma gecikmesi (yalnızca karar üreten pencereler değil, ClickHouse'a yazılan **6426 pencerenin tamamı** üzerinden) v3.0 raporlama kuralı gereği ayrı satır olarak sunulmaktadır:

| Kontrol Modu | Toplam Pencere | Ort. Kapanma (ms) | p50 (ms) | p95 (ms) | Maks. (ms) | Teknik Açıklama |
|---|---:|---:|---:|---:|---:|---|
| `fixed` (9 koşum) | `3213` | `2059.3` | `2066` | `2512` | `3014` | 5 sn simülasyon watermark'ı + 1 sn Spark trigger (`50 ms/adım` hızda) |
| `adaptive` (9 koşum) | `3213` | `4055.8` | `4071` | `4444` | `4944` | `SYNC_MODE=true` pencere sınırındaki `2000 ms` bekleme duvar saati farkına eklenir |

![Uçtan Uca Gecikme Dağılımı ve Katman Bazlı Kırılım](../analysis/outputs/figures/05_latency_breakdown.png)

Grafikte açıkça görüldüğü üzere uçtan uca gecikmenin **%97.0'ı (`4037.0 ms`)** tasarım gereği geç olay toleransı için konulan 5 sn'lik Spark watermark beklemesinden kaynaklanmaktadır. Pencere kapandığı andan itibaren Kafka → Karar Servisi (`40.1 ms`) → Kafka → TraCI `setProgram()` (`85.9 ms`) zincirinin tamamı ortalama **`126.0 ms`** içinde tamamlanmaktadır.

### 12.2. Akış Sürekliliği ve İşlenen Kayıt Hızı (Throughput)
- **Akış sürekliliği:** 18 koşumun tamamında her kavşakta `119 / 120` pencere (toplam `357 / 360` pencere = **`%99.17`**) kayıpsız olarak ClickHouse `traffic.junction_metrics` tablosuna yazılmıştır (hedef `>= %99` tüm koşumlarda sağlandı). Eksik görünen tek son pencere (`[1190, 1200)`), simülasyon `t=1200 sn`'de bittiği için `5 sn` watermark kapanma koşulu olan `t >= 1205 sn` olayının gelmemesinden kaynaklanan beklenen bir akış sınır etkisidir; orta pencerelerde **sıfır pencere kaybı** vardır.
- **İşlenen kayıt hızı (duvar saati bazlı):** Sabit zamanlı modda (`komut beklemesiz`) ortalama **`231.9 ± 0.7 kayıt/sn`**, adaptif `SYNC_MODE=true` modda ise pencere başı 2 sn deterministik bekleme dahil **`51.5 ± 0.4 kayıt/sn`** (her iki modda simülasyon zamanı bazında tam `13.0 kayıt/sim-sn` = 13 şerit/sn) işlenmiştir.

![18 Koşumda Akış Sürekliliği ve Spark İşleme Hızı](../analysis/outputs/figures/06_continuity_and_throughput.png)

### 12.3. Grafiklerle Karşılaştırmalı Trafik Analizi
Bölüm A Bölüm 7'deki 3-seed istatistik tabloları aşağıdaki dört karşılaştırmalı grafikle görsel olarak desteklenmektedir:

![Senaryo Bazlı Trafik Performansı Karşılaştırması](../analysis/outputs/figures/01_scenario_bar_comparison.png)

![Adaptif Kontrolün Yön-Duyarlı Yüzde İyileşmesi](../analysis/outputs/figures/02_improvement_summary.png)

- **S2 (`seed=42`) Zaman Serisi:** 250–850 sn ana yön zirve talebi sırasında sabit zamanlı kontrolde koridor toplam kuyruğu `60+` araç piklerine ulaşırken, adaptif kontrolün `K2` ve `K3` üzerinde devreye aldığı `PLAN_HIGH_MAIN` geçişleri kuyruk tepelerini belirgin biçimde baskılamıştır (bekleme süresi `+%38.33`, ortalama kuyruk `+%31.94` iyileşme).

![S2 Ana Yön Yoğunluğu Kuyruk Zaman Serisi ve Plan Değişimleri](../analysis/outputs/figures/03_s2_queue_timeseries.png)

- **S3 (`seed=42`) Zaman Serisi:** 250–850 sn yan yol yoğunluğu ve 300–800 sn K2 doğu ana yaklaşımı şerit kapanması altında adaptif kontrol `PLAN_HIGH_MAIN` ve `PLAN_HIGH_SIDE` arasında dinamik geçişler yaparak ana yön kuyruğunu (`2.65 → 2.14 araç`) ve genel ortalama kuyruğu (`+%4.59`) azaltmış, toplam araç akışını (`+%1.05`) artırmıştır.

![S3 Bozulma Senaryosu Kuyruk Zaman Serisi ve Şerit Kapanması](../analysis/outputs/figures/04_s3_queue_timeseries.png)

---

## 13. Genel Tartışma, Kısıtlar ve Gelecek Çalışmalar

### 13.1. Temel Bulguların Değerlendirilmesi
1. **Tek yönlü baskın yoğunlukta yüksek etkinlik (`S2`):** Ana arterde ani talep artışı oluştuğunda kural tabanlı adaptif kontrol **7 trafik metriğinin tamamında** iyileşme sağlamış; ortalama bekleme süresini **`%38.33`** (`56.17 → 34.64 sn`), ortalama kuyruğu **`%31.94`** (`5.43 → 3.70 araç`), ortalama duruş sayısını **`%14.80`** ve seyahat süresini **`%12.86`** düşürürken ortalama hızı **`%11.16`** yükseltmiştir. Bekleme süresindeki standart sapmanın `5.20 sn`'den `2.09 sn`'ye gerilemesi, sistemin farklı trafik tohumları altında daha kararlı tepki verdiğini göstermektedir.
2. **Sakin trafikte salınım önleme (`S1`):** 3 ardışık pencere onayı, hysteresis ara bantları ve `40 sn` cooldown sayesinde düşük talepte gereksiz plan değişimleri önlenmiş (`2, 0, 2` karar) ve sabit zamanlı baz performans bozulmadan korunmuştur (`bekleme -0.07%`, `kuyruk +0.39%`).
3. **Çift yönlü doygunluk + fiziksel darboğazda ödünleşim (`S3`):** Yan yolların aşırı yüklendiği ve aynı anda K2'de şerit kapandığı bozulma senaryosunda sistem toplam ortalama kuyruğu (`+%4.59`) ve koridor throughput'unu (`+%1.05`) iyileştirirken, bir yöne uzun yeşil verildiğinde diğer yönde geçici duruş (`-%17.39`) ve hafif bekleme (`-%2.36`) artışı oluşmuştur. Bu dürüst deneysel bulgu, yerel eşik tabanlı kontrolün kapasitenin fiziksel olarak yarıya düştüğü senaryolarda tek başına sınırlı kalabildiğini göstermektedir.
4. **Büyük veri hattının gerçek zamanlı uygunluğu:** Tüm 8 servis ~2.46 GB canlı bellek tüketimiyle standart bir dizüstü bilgisayarda kararlı çalışmış; `%99.17` süreklilik ve watermark hariç **`126.0 ms`** aktif kontrol gecikmesi ile kapalı çevrim trafik kontrolü için yeterli tepki hızını kanıtlamıştır.

### 13.2. Kısıtlar ve Gelecek Çalışmalar
- **Kavşak bağımsızlığı:** Mevcut karar motoru `K1`, `K2` ve `K3`'ü birbirinden bağımsız değerlendirmektedir. Gelecek çalışmalarda komşu kavşaklar arası faz kayması (*green-wave offset*) koordinasyonu eklenerek özellikle `S3` gibi karmaşık bozulmalarda duruş sayısı daha da azaltılabilir.
- **Watermark–gecikme dengesi:** `5 sn` watermark geç olay güvenliğini sağlarken toplam E2E süresini ~`4.16 sn`'ye taşımaktadır. Gerçek saha kurulumlarında düşük gecikmeli sensör ağlarıyla `watermark_sim_s` `2–3 sn` bandına çekilerek tepki süresi kısaltılabilir.
- **Gerçek veri entegrasyonu:** Modüler Kafka sözleşmesi sayesinde `producer` katmanı değiştirilerek SUMO yerine gerçek loop dedektör veya kamera tabanlı araç sayım akışları doğrudan mevcut Spark–Karar–ClickHouse–Grafana hattına bağlanabilir.
