# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

**Teknik Proje Raporu** | Sürüm: `v1.0` | Tarih: Aralık 2026

---

## Özet

Kentsel ana arterlerde kullanılan sabit zamanlı sinyal kontrolörleri, yönlü talep artışları ve yerel kapasite kayıpları karşısında yetersiz kalabilmektedir. Bu raporda, söz konusu soruna yönelik olarak gerçek zamanlı büyük veri bileşenleri üzerine kurulan kapalı çevrim bir adaptif sinyal kontrol sistemi ele alınmaktadır. Çalışma alanı olarak Antalya / Alanya Merkez'deki 25 Metrelik Yol (Şevket Tokuş Caddesi) seçilmiş; koridor üzerindeki ardışık üç sinyalize kavşak (`K1`, `K2`, `K3`) ve bu kavşaklara ait 13 giriş şeridi (`9 main`, `4 side`) OpenStreetMap verisinden Eclipse SUMO `1.29.0` ağına aktarılmıştır. Sistem; SUMO/TraCI, Apache Kafka `3.8.0` (KRaft, 4 topic), Apache Spark Structured Streaming `3.5.3`, eşik tabanlı karar servisi (`decision_service`), ClickHouse `24.8` ve Grafana `11.2.0` bileşenlerinden oluşan 8 servisli bir Docker Compose yapısında çalıştırılmıştır.

Değerlendirmede normal trafik (`S1`), ana yönde yüksek yoğunluk (`S2`) ve yan yol yoğunluğu ile şerit kapanmasının birlikte görüldüğü bozulma (`S3`) senaryoları kullanılmıştır. Her senaryo 3 rastgele tohum (`42`, `100`, `2026`) ve 2 kontrol modu (`fixed`, `adaptive`) ile koşturulmuş, böylece toplam 18 deterministik deney (`1200 sn`, `SYNC_MODE=true`) elde edilmiştir. Koşumların tamamı `0` teleport, `0` çarpışma ve `%99.17` (`357/360` pencere) akış sürekliliği ile tamamlanmıştır. En belirgin kazanım `S2` senaryosunda görülmüş; adaptif kontrolle ortalama bekleme süresi `%38.33`, ortalama kuyruk `%31.94`, duruş sayısı `%14.80` ve seyahat süresi `%12.86` azalmış, ortalama hız ise `%11.16` artmıştır. `S1` senaryosunda gereksiz plan değişikliği yapılmadığından sabit zamanlı performans korunmuştur. `S3` senaryosunda ortalama kuyruk (`+%4.59`) ve araç akışı (`+%1.05`) iyileşirken bekleme süresi ve duruş sayısında hafif artış kaydedilmiştir. 69 plan değişikliği üzerinden ölçülen aktif kontrol gecikmesi, 5 sn watermark beklemesi hariç ortalama `126.0 ms` olmuş; sistemin canlı bellek kullanımı ~`2.46 GB` düzeyinde kalmıştır.

---

## 1. Giriş, Problem Tanımı ve Kapsam Sınırları

### 1.1. Problem Tanımı ve Motivasyon
Kentsel ana arterlerde yaygın biçimde kullanılan sabit zamanlı (*fixed-time*) sinyal kontrolörleri, önceden belirlenmiş yeşil ve çevrim süreleriyle çalışır. Talebin gün içinde dengeli seyrettiği koşullarda bu yaklaşım yeterli olabilir. Ancak ana arter boyunca kısa sürede yükselen trafik hacmi sabit yeşil sürelerinin kapasitesini aştığında kavşak girişlerinde kuyruklar hızla büyür ve tıkanıklık koridor boyunca yayılır. Benzer bir dengesizlik, bir şeridin kapanması ya da yan yollardan beklenmeyen yoğunlukta araç katılması durumunda da ortaya çıkar ve ilgili yaklaşımda uzun gecikmelere yol açar.

Bu çalışmada, mikroskobik trafik simülasyonundan (SUMO) saniye bazında elde edilen şerit verileri gerçek zamanlı bir veri hattı üzerinden işlenerek (**SUMO/TraCI → Apache Kafka → Apache Spark Structured Streaming → Eşik Tabanlı Karar Servisi → TraCI Geri Besleme**) kapalı çevrim adaptif sinyal kontrolü gerçekleştirilmiştir. Kavşaklardaki yoğunluk 10 saniyelik simülasyon zamanı pencerelerinde izlenmekte, sinyal planları kuyruk ve doluluk eşiklerine göre güncellenmekte ve elde edilen sonuçlar aynı başlangıç koşullarındaki sabit zamanlı kontrolle karşılaştırılmaktadır.

### 1.2. Katman Ayrımı ve Kapsam Sınırları
Tasarımda katmanlar arasındaki sorumluluk ayrımı kesin biçimde korunmuştur. Spark Structured Streaming katmanı yalnızca olay zamanı (`sim_time`) tabanlı pencereleme ve kavşak bazlı toplulaştırma yapar; `spark_streaming/` paketinde karar mantığı, eşik değerlendirmesi, plan adı veya `traci.trafficlight.setProgram()` çağrısı bulunmaz. Karar mantığı `decision_service/` servisinde, sinyal planlarının uygulanması ise `producer/command_applier.py` modülünde yer alır. Servisler birbirleriyle yalnızca ortak Kafka sözleşmeleri (`configs/topics.yaml`, `configs/schemas.json`) üzerinden haberleşir.

Makine öğrenmesi ve pekiştirmeli öğrenme tabanlı yöntemler (ör. MADQN, QMIX, MAPPO) ile CO₂ emisyon modellemesi çalışmanın kapsamı dışında tutulmuştur. Kontrol yaklaşımı, deterministik ve tekrarlanabilir sonuçlar üretmesi amacıyla eşik, hysteresis, ardışık pencere ve cooldown kurallarına dayandırılmıştır.

---

## 2. Çalışma Alanı, Yol Ağı ve Senaryo Tasarımı

### 2.1. Seçilen Kentsel Koridor ve Harita Kaynağı
Çalışma alanı olarak Antalya / Alanya Merkez'de doğu–batı doğrultusunda uzanan **25 Metrelik Yol (Şevket Tokuş Caddesi)** seçilmiştir. Arter batıda Yunus Emre Caddesi, doğuda ise Hasan Akçalıoğlu Caddesi ile devam etmektedir. Koridorun tercih edilmesinde birbirine doğrudan bağlı 3 ardışık sinyalize kavşak içermesi, ana arter (`main`) ile dik kesen yan yollar (`side`) arasında belirgin bir ayrım bulunması ve kavşaklar arası mesafelerin (~723 m ve ~265 m) kuyruk oluşumu ile yayılımının gözlenmesine elverişli olması etkili olmuştur. Harita verisi **OpenStreetMap API v0.6** (`https://api.openstreetmap.org/api/0.6/map`) üzerinden indirilmiş ve Tablo 1'deki sınırlarla SUMO ağına dönüştürülmüştür.

**Tablo 1:** Seçilen yol koridoru, harita kaynağı ve ağ dönüştürme sınırları.

| Parametre | Değer |
|---|---|
| Bölge / Ana Arter | Antalya / Alanya Merkez, 25 Metrelik Yol (Şevket Tokuş Caddesi) |
| Harita Kaynağı | OpenStreetMap (OSM) API v0.6 |
| Ham OSM Sınır Kutusu (Bounding Box) | `min_lon=31.9880`, `min_lat=36.5410`, `max_lon=32.0120`, `max_lat=36.5520` |
| SUMO Koridor Kırpma Sınırları | `31.9920, 36.5458, 32.0085, 36.5502` |
| Projeksiyon (`corridor.net.xml`) | UTM Zone 36N (`+proj=utm +zone=36 +ellps=WGS84 +datum=WGS84 +units=m +no_defs`) |
| Dönüştürülmüş Ağ Sınırları (`convBoundary`) | `0.00, 0.00, 1702.27, 679.96` (m) |
| Ağ Büyüklüğü | `471` kenar (edge), `199` düğüm (junction), `3` trafik ışığı (`K1`, `K2`, `K3`) |

### 2.2. K1–K3 Kavşak Dizilimi ve Şerit Eşleme (`lane_map.json`)
Koridor üzerindeki kavşaklar batıdan doğuya `K1`, `K2` ve `K3` olarak adlandırılmıştır. `K1 ↔ K2` (~723 m kuş uçuşu) ve `K2 ↔ K3` (~265 m kuş uçuşu) arasında her iki yönde kesintisiz araç bağlantısı bulunduğu doğrulanmıştır. `sumo/network/lane_map.json` dosyasında tanımlı 13 giriş şeridinin (`9 main`, `4 side`) kavşaklara göre dağılımı Tablo 2'de verilmiştir.

**Tablo 2:** `K1`, `K2` ve `K3` kavşak konumları ve `lane_map.json` yaklaşım eşlemeleri.

| Kavşak | Kesişen Caddeler | Koordinat (`lat, lon`) | SUMO XY (m) | `main` Giriş Şeritleri | `side` Giriş Şeritleri | Toplam Şerit |
|---|---|---|---|---|---|---:|
| **K1** | Şevket Tokuş Cad. / Yunus Emre Cad. × Stad Cad. | `36.547276, 31.994866` | `(331.52, 272.24)` | `187029079#16_0`, `187029079#16_1`, `73067810#7_0`, `73067810#7_1` (**4**) | `1575184032#10_0` (**1**) | **5** |
| **K2** | Şevket Tokuş Cad. × Yayla Yolu Cad. | `36.547183, 32.002927` | `(1054.29, 254.51)` | `187029079#4_0`, `187029079#4_1`, `72037277#7_0` (**3**) | `71906036#9_0`, `71906036#9_1` (**2**) | **5** |
| **K3** | Şevket Tokuş Cad. / Hasan Akçalıoğlu Cad. × Hacet Cad. | `36.547361, 32.005956` | `(1319.26, 265.67)` | `72037277#12_0`, `904454958#0_0` (**2**) | `37136413#9_0` (**1**) | **3** |
| **Toplam** | **3 Bağlantılı Sinyalize Kavşak** | — | — | **9 `main` şeridi** | **4 `side` şeridi** | **13** |

### 2.3. OSM → SUMO Dönüşüm Süreci ve Ağ Doğrulaması
Ham OSM haritası (`sumo/network/map.osm`), `netconvert` aracıyla aşağıdaki parametreler kullanılarak dönüştürülmüştür:

```bash
netconvert \
  --osm-files sumo/network/map.osm \
  --output-file alanya_cropped.net.xml \
  --tls.guess-signals --ramps.guess --geometry.remove --junctions.join \
  --junctions.join-dist 25 \
  --tls.join \
  --keep-edges.by-vclass passenger \
  --keep-edges.in-geo-boundary 31.9920,36.5458,32.0085,36.5502 \
  --remove-edges.isolated \
  --output.street-names
```

Dönüşümde `--junctions.join --junctions.join-dist 25` ve `--tls.join` seçenekleriyle bölünmüş arterdeki birbirine yakın düğümler tek bir sinyalize kavşakta birleştirilmiş, `--keep-edges.by-vclass passenger` ve `--remove-edges.isolated` seçenekleriyle yaya/bisiklet yolları ve kopuk kenarlar ağdan çıkarılmıştır. Ardından ağ plain-XML biçimine aktarılmış, üç kavşağın hem `junction` hem de `tlLogic` kimlikleri OSM cluster kimliklerinden `K1`, `K2`, `K3` olarak değiştirilmiş ve ağ `netconvert` ile yeniden derlenerek `sumo/network/corridor.net.xml` elde edilmiştir.

Elde edilen ağ SUMO'da hatasız yüklenmiştir. Her kavşak için `<request foes="..."/>` matrisi incelenmiş; aynı fazda çakışan iki harekete eşzamanlı öncelikli yeşil (`G`) verilmediği (`0` çakışma) ve `K1 ↔ K2 ↔ K3` arasında çift yönlü kesintisiz yol bulunduğu doğrulanmıştır.

### 2.4. Trafik Senaryoları (S1, S2, S3) ve Deney Tasarımı
Sabit zamanlı (`fixed`) ve adaptif (`adaptive`) kontrolün adil biçimde karşılaştırılabilmesi için her senaryo-tohum kombinasyonunda aynı yol ağı (`corridor.net.xml`), aynı rota dosyası (`.rou.xml`), aynı simülasyon süresi (`0–1200 sn`, `step-length = 1.0 sn`) ve aynı başlangıç koşulları kullanılmıştır. Rota dosyaları (`sumo/scenarios/{SENARYO}_seed{SEED}.rou.xml`) ve yapılandırmalar (`sumo/scenarios/{SENARYO}_seed{SEED}.sumocfg`), `sumo/scenarios/generate_scenarios.py` betiği ile üç tohum (**`42`, `100`, `2026`**) için Poisson (üstel aralıklı) kalkış süreci kullanılarak üretilmiştir. Araç bileşimi `%88` binek (`car`), `%8` hafif ticari (`van`) ve `%4` otobüs (`bus`) olarak belirlenmiştir. 3 senaryo, 2 kontrol modu ve 3 tohumun birleşimiyle toplam 18 deney koşumu tasarlanmıştır.

`S1` (normal trafik) senaryosunda 0–1200 sn boyunca ana arter ve yan yollarda dengeli bir baz talep uygulanmaktadır; sabit zamanlı kontrolde bu senaryo hiçbir pencerede `high_enter = 12.0` eşiğine ulaşmamaktadır. `S2` (ana yönde yüksek yoğunluk) senaryosunda baz akışa ek olarak **250–850 sn** aralığında ana koridorun iki yönünde (`main_WE_full: 720 araç/saat`, `main_EW_full: 780 araç/saat`) zirve talep tanımlanmıştır. `S3` (bozulma) senaryosunda ise aynı aralıkta K1, K2 ve K3 yan yollarından yoğun katılım uygulanmaktadır. Buna ek olarak `sumo/scenarios/S3_disruption.add.xml` dosyasındaki `<rerouter>` (`closingLaneReroute`) tanımıyla **300–800 sn** aralığında K2 doğu ana yaklaşımının sağ şeridi (`187029079#4_0`) tüm araçlara (`disallow="all"`) kapatılmakta ve bu yaklaşımın kapasitesi yarıya düşürülmektedir. Senaryolara ait akış oranları Tablo 3'te özetlenmiştir.

**Tablo 3:** Senaryo bazlı araç akış oranları (`araç/saat`) ve bozulma tanımları.

| Rota / Yaklaşım | S1 (0–1200 sn) | S2 Baz (0–250 / 850–1200 sn) | S2 Zirve (250–850 sn) | S3 Baz (0–250 / 850–1200 sn) | S3 Bozulma (250–850 sn) |
|---|---:|---:|---:|---:|---:|
| `main_WE_full` (K1 → K2 → K3) | 150 | 180 / 170 | **720** | 170 / 160 | 210 |
| `main_EW_full` (K3 → K2 → K1) | 165 | 200 / 185 | **780** | 190 / 180 | 270 |
| `side_K1_to_south` / `side_K1_to_east` (Stad Cad.) | 65 / 35 | 70 / 40 | 90 / 50 | 80–70 / 45–40 | **460 / 240** |
| `side_K2_to_west` / `side_K2_to_east` (Yayla Yolu) | 60 / 45 | 65 / 45 | 80 / 55 | 75–65 / 55–45 | **420 / 280** |
| `side_K3_to_east` / `side_K3_to_west` (Hacet Cad.) | 55 / 30 | 55 / 35 | 65 / 40 | 65–55 / 40–35 | **260 / 160** |
| Ek Bozulma (`S3_disruption.add.xml`) | Yok | Yok | Yok | Yok | **300–800 sn: `187029079#4_0` kapalı** |

Sabit zamanlı referans planla yapılan 9 ön doğrulama koşumunda hata, gridlock veya teleport gözlenmemiştir.

---

## 3. Yazılım Mimarisi ve Büyük Veri Altyapısı

### 3.1. Genel Kapalı Çevrim Mimari ve 4-Topic Veri Akışı
Sistemde simülasyon, akış analizi, karar verme, zaman serisi depolama ve izleme görevleri birbirinden yalıtılmış **8 Docker Compose servisi** tarafından yürütülmektedir. Katmanlar arasındaki haberleşme, **Apache Kafka (KRaft)** üzerinde tanımlı **4 şema doğrulamalı topic** aracılığıyla sağlanmaktadır (Şekil 1).

![4-Topic Kapalı Çevrim Sistem Mimarisi ve Veri Akışı](figures/architecture_4topic.png)
*Şekil 1: 8 servisli ve 4 Kafka topic'li kapalı çevrim adaptif trafik sinyal kontrol mimarisi.*

Kapalı çevrimdeki veri akışı aşağıdaki adımlardan oluşmaktadır:
1. `producer` (SUMO `1.29.0` + TraCI) her simülasyon saniyesinde 13 giriş şeridinin metriklerini `traffic.raw.junction` topic'ine yazar.
2. `spark` (Spark Structured Streaming `3.5.3`) olay zamanı (`sim_time`) tabanlı 10 sn pencerelerde toplulaştırma yapar ve sonuçları `foreachBatch` içinde hem `traffic.metrics.windowed` topic'ine hem de ClickHouse `traffic.junction_metrics` tablosuna aktarır.
3. `decision_service` pencere metriklerini eşik, hysteresis, ardışık pencere ve cooldown kurallarına göre değerlendirir; yalnızca plan değişikliği gerektiğinde `traffic.control.commands` topic'ine komut yayınlar.
4. `producer/command_applier.py`, aktif `run_id` ile eşleşen komutları `traci.trafficlight.setProgram()` ile uygular; uygulama zamanını (`applied_ts_ms`) ve uçtan uca gecikmeyi (`e2e_latency_ms`) `traffic.control.decisions` topic'ine yazar.
5. `decision_sink` karar kayıtlarını ClickHouse `traffic.signal_changes` ve `traffic.system_latency` tablolarına kaydeder; Grafana `11.2.0` bu tabloları Native port `9000` üzerinden görselleştirir.

Tüm servisler ortak `configs/topics.yaml` ve `configs/schemas.json` sözleşmelerini kullanmaktadır (Tablo 4). Mesaj anahtarı olarak `junction_id` (`K1`, `K2`, `K3`) seçildiğinden ve her topic 3 partition ile oluşturulduğundan, bir kavşağa ait olaylar aynı partition içinde zaman sırası korunarak iletilmektedir.

**Tablo 4:** 4 Kafka topic sözleşmesi, üretici/tüketici eşlemeleri ve taşınan zaman damgaları.

| # | Kafka Topic | Üreten | Tüketen | Partition / Key | Alan Sayısı | Taşınan Zaman Damgaları |
|---|---|---|---|---|---:|---|
| 1 | `traffic.raw.junction` | `producer` (TraCI) | `spark` | `3` / `junction_id` | 15 | `sim_time`, `event_ts_ms` |
| 2 | `traffic.metrics.windowed` | `spark` (`foreachBatch`) | `decision_service`, ClickHouse | `3` / `junction_id` | 17 | `window_start_sim_s`, `window_end_sim_s`, `max_event_ts_ms`, `spark_ts_ms` |
| 3 | `traffic.control.commands` | `decision_service` | `producer` (Applier) | `3` / `junction_id` | 10 | `sim_time_trigger`, `max_event_ts_ms`, `spark_ts_ms`, `decision_ts_ms` |
| 4 | `traffic.control.decisions` | `producer` (Applier) | `decision_sink` → ClickHouse | `3` / `junction_id` | 15 | `applied_sim_time`, `max_event_ts_ms`, `spark_ts_ms`, `decision_ts_ms`, `applied_ts_ms`, `e2e_latency_ms` |

### 3.2. Apache Kafka (KRaft) ve Spark Structured Streaming Tasarımı
Kafka, Zookeeper'ın getireceği ek bellek yükünden kaçınmak amacıyla tek düğümlü KRaft (broker + controller) kipinde çalıştırılmıştır (`apache/kafka:3.8.0`, JVM heap `-Xms512m -Xmx512m`, konteyner limiti `1024m`). Konteynerler arası trafik için `INTERNAL://kafka:9092`, host erişimi için `EXTERNAL://localhost:9094` dinleyicileri tanımlanmıştır. Tek seferlik çalışan `kafka-init` servisi (`128m`), `kafka` servisi `healthy` durumuna geçtikten sonra `infra/kafka/create-topics.sh` betiğiyle 4 topic'i (`--if-not-exists`, 3 partition, replication factor 1) oluşturup sonlanmaktadır.

Spark Structured Streaming katmanı `apache/spark:3.5.3-python3` imajında `--driver-memory 1g` ve `shuffle.partitions=3` ayarlarıyla çalışmaktadır. Ham şerit akışında duvar saati yerine SUMO simülasyon zamanı (`sim_time`) UTC olay zamanına dönüştürülerek kullanılmakta; pencereleme `10 sn` tumbling pencere, `5 sn` watermark, `1 sn` micro-batch trigger ve `outputMode="append"` ayarlarıyla yapılmaktadır. Her `(run_id, junction_id, pencere)` için `lane_map.json`'daki şerit sayıları kullanılarak saniye başına ortalama `main_queue_sum`, `side_queue_sum`, `total_queue`, `max_lane_queue`, `avg_waiting_s`, `avg_speed_mps`, `avg_occupancy_pct`, `record_count` ve `max_event_ts_ms` değerleri hesaplanmaktadır. Sonuçlar, ağır JDBC sürücüleri yerine `foreachBatch` içindeki `DualBatchWriter` ile önce `confluent-kafka`, ardından `clickhouse-connect` (HTTP `8123`) üzerinden iki hedefe yazılmaktadır.

Ardışık deneylerde `sim_time` her koşumda `0`'dan başladığından, checkpoint korunursa önceki koşumdan kalan watermark (ör. `1195 sn`) yeni koşumun olaylarının geç veri olarak düşürülmesine neden olur. Bu nedenle her koşumdan önce `spark` konteyneri `--force-recreate` (`--reset-checkpoint`) ile yeniden başlatılmakta ve yalnızca aktif koşumun olaylarının işlenmesi için `TARGET_RUN_ID` filtresi uygulanmaktadır.

### 3.3. ClickHouse Zaman Serisi Şeması ve Karar Yazıcısı (`decision_sink`)
ClickHouse (`clickhouse/clickhouse-server:24.8`, `1024m`) ilk açılışta `clickhouse/init/01_schema.sql` dosyasını çalıştırarak `traffic` veritabanında Tablo 5'teki 4 `MergeTree` tablosunu oluşturmaktadır.

**Tablo 5:** ClickHouse `traffic` veritabanı `MergeTree` tabloları ve türetilmiş kolonlar.

| Tablo | Sıralama Anahtarı (`ORDER BY`) | Yazan Bileşen | Amaç ve Türetilmiş (`MATERIALIZED`) Kolonlar |
|---|---|---|---|
| `traffic.junction_metrics` | `(run_id, junction_id, window_start_sim_s)` | Spark (`foreachBatch`) | 10 sn kavşak metrikleri; Grafana zaman ekseni için `ts = fromUnixTimestamp64Milli(spark_ts_ms)` |
| `traffic.signal_changes` | `(run_id, junction_id, applied_sim_time)` | `decision_sink` | Plan değişim tarihçesi (`prev_plan → new_plan`, `density_level`, `reason`, `ts`) |
| `traffic.system_latency` | `(run_id, junction_id, applied_sim_time)` | `decision_sink` | 4 zaman damgası + otomatik hesaplanan katman gecikmeleri: `spark_ms`, `decision_ms`, `traci_ms`, `ts` |
| `traffic.experiment_summary` | `(scenario, control_mode, seed)` | `run_experiments.py` | 18 deneyin SUMO XML özet metrikleri (12 kolon) |

`clickhouse/decision_sink/sink.py` (`python:3.12-slim`, `256m`) servisi `traffic.control.decisions` topic'ini dinleyerek kayıtları küçük paketler halinde (`SINK_BATCH_SIZE=100` veya `1.0 sn` zaman aşımı) `signal_changes` ve `system_latency` tablolarına yazmaktadır. Kafka offset'i yalnızca ClickHouse yazımı başarıyla tamamlandıktan sonra elle commit edildiğinden en az bir kez (*at-least-once*) teslim garantisi sağlanmaktadır.

### 3.4. Docker Compose Orkestrasyonu, Bellek Bütçesi ve Modülerlik
Tüm servisler tek bir `docker-compose.yml` dosyasında, ortak `traffic-net` köprü ağı altında tanımlanmıştır. Spark `startingOffsets=latest` ile okuma yaptığından, `producer`'ın Spark Kafka'ya abone olmadan başlaması ilk pencerelerde veri kaybına yol açabilir. Bunu önlemek için `spark` servisine `pgrep -f streaming_job.py && find /tmp/spark-checkpoints -name metadata` biçiminde özel bir sağlık kontrolü eklenmiş ve `producer`'ın başlatılması bu kontrole bağlanmıştır. Spark Kafka bağlayıcı JAR'ları `spark-ivy` adlı kalıcı volume'da önbelleklendiğinden yeniden başlatmalarda tekrar indirilmemektedir.

18 deney sırasında `docker stats --no-stream` ile ölçülen canlı bellek kullanımı ~`2.46 GB` olup ~`5.2 GB` olarak planlanan bütçenin oldukça altında kalmıştır (Tablo 6).

**Tablo 6:** 8 servisli Docker Compose orkestrasyonu, bellek limitleri ve ölçülen canlı RAM kullanımı.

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

Servislerde sabit kodlanmış eşik, topic adı veya senaryo bulunmamaktadır. Host üzerindeki `./configs/` dizini `spark`, `decision_service`, `decision_sink` ve `producer` konteynerlerine salt okunur olarak (`/opt/configs:ro`, `CONFIG_DIR=/opt/configs`) bağlanmaktadır. Senaryo (`SCENARIO`), kontrol modu (`CONTROL_MODE`), tohum (`SEED`), süre (`SIM_DURATION_S`), simülasyon hızı (`SIM_STEP_DELAY_MS`), senkron/asenkron kip (`SYNC_MODE`) ve XML kayıt ayarları (`SAVE_SUMO_OUTPUTS`, `SUMO_OUTPUTS_DIR`) yalnızca `.env` dosyası veya ortam değişkenleri ile, imaj yeniden derlenmeden değiştirilebilmektedir.

### 3.5. Kullanılan Araç ve Üçüncü Taraf Kütüphane Sürümleri
Geliştirme, çalıştırma ve analiz aşamalarında kullanılan araç ve kütüphane sürümleri Tablo 7'de listelenmiştir.

**Tablo 7:** Proje genelinde kullanılan araç ve üçüncü taraf kütüphane sürümleri.

| Bileşen / Paket | Sürüm | Kullanım Yeri |
|---|---|---|
| Harita Verisi | OpenStreetMap API v0.6 | Gerçek yol ağı kaynağı (Alanya) |
| Eclipse SUMO (`eclipse-sumo`, `sumo-data`, `traci`, `sumolib`) | `1.29.0` | Mikroskobik trafik simülasyonu ve TraCI köprüsü |
| Docker Engine / Compose | `29.5.2` / Compose `v2` | 8 servisin konteyner orkestrasyonu |
| Python (`producer`, `decision_service` / `decision_sink` / yerel `.venv`) | `3.11-slim` / `3.12-slim` / `3.9.6` | Python servis çalışma ortamları |
| Apache Kafka (KRaft) | `3.8.0` (`apache/kafka:3.8.0`) | 4 topic'li gerçek zamanlı mesaj aracısı |
| Apache Spark / PySpark | `3.5.3` (`apache/spark:3.5.3-python3`) | 10 sn `sim_time` pencereleme ve toplulaştırma |
| Spark Kafka Bağlayıcısı | `spark-sql-kafka-0-10_2.12:3.5.3` | Spark Structured Streaming Kafka entegrasyonu |
| ClickHouse | `24.8` (`clickhouse/clickhouse-server:24.8`) | Zaman serisi metrik, karar ve gecikme depolama |
| Grafana + ClickHouse Eklentisi | `11.2.0` (`grafana-clickhouse-datasource`) | 5 bloklu canlı izleme paneli |
| `confluent-kafka` | `2.5.3` | Producer, Spark sink ve Karar Servisi Kafka istemcisi |
| `clickhouse-connect` | `0.8.18` | Spark `foreachBatch` ve `decision_sink` HTTP yazıcısı |
| `PyYAML` / `python-dotenv` | `6.0.2` / `1.0.1` | Sözleşme/eşik YAML ve `.env` okuyucu |
| `pandas` / `numpy` / `matplotlib` | `3.1.2` / `2.5.5` / `3.11.2` | 3-seed istatistiksel analiz, tablolar ve 300 DPI grafikler |
| `experiments/` (koşucu & XML ayrıştırıcı) | Python stdlib (`urllib`, `ElementTree`, `csv`) | 18 deney otomasyonu ve ClickHouse HTTP yazımı |

---

## 4. Adaptif Sinyal Planları ve Eşik Tabanlı Karar Motoru

### 4.1. Sinyal Planları ve Faz Geçiş Güvenliği (`tls_plans.add.xml`)
`sumo/network/tls_plans.add.xml` dosyasında her kavşak için `configs/thresholds.yaml` ile aynı adları taşıyan 4 adaptif plan (`PLAN_LOW`, `PLAN_MEDIUM`, `PLAN_HIGH_MAIN`, `PLAN_HIGH_SIDE`) ve sabit zamanlı referansı temsil eden `PLAN_FIXED` tanımlanmıştır (Tablo 8). Planların tamamı orijinal `corridor.net.xml` ağındaki 4 fazlı yapıyı izlemektedir: Faz 0'da `main` yeşil, Faz 1'de `main` sarı, Faz 2'de `side` yeşil ve Faz 3'te `side` sarı yanmaktadır. Orijinal ağda tüm-kırmızı fazı bulunmadığından bu süre `0 sn` olarak alınmıştır. SUMO, ek dosyadaki son `<tlLogic>` tanımını `t=0` anında aktif program olarak yüklediği için `PLAN_FIXED` her kavşakta en sona yerleştirilmiştir.

**Tablo 8:** `K1`, `K2` ve `K3` kavşakları için sinyal planı faz ve çevrim süreleri.

| Plan (`programID`) | Faz 0 (`main` Yeşil) | Faz 1 (`main` Sarı) | Faz 2 (`side` Yeşil) | Faz 3 (`side` Sarı) | Tüm-Kırmızı | Toplam Çevrim | Hedef Kullanım |
|---|---:|---:|---:|---:|---:|---:|---|
| **`PLAN_LOW`** | 24 sn | 6 sn | 18 sn | 6 sn | 0 sn | **54 sn** | Düşük yoğunlukta kısa çevrimle bekleme azaltma |
| **`PLAN_MEDIUM`** | 36 sn | 6 sn | 24 sn | 6 sn | 0 sn | **72 sn** | Orta yoğunlukta ana artere hafif öncelikli dengeli akış |
| **`PLAN_HIGH_MAIN`** | 60 sn | 6 sn | 16 sn | 6 sn | 0 sn | **88 sn** | Ana arter yoğunluğunda (`S2`) ana yön kapasitesini artırma |
| **`PLAN_HIGH_SIDE`** | 20 sn | 6 sn | 54 sn | 6 sn | 0 sn | **86 sn** | Yan yol yoğunluğunda (`S3`) yan yol kuyruğunu tahliye etme |
| **`PLAN_FIXED`** *(t=0 baz)* | 39 sn | 6 sn | 39 sn | 6 sn | 0 sn | **90 sn** | Sabit zamanlı referans plan (`corridor.net.xml` ile birebir) |

`traci.trafficlight.setProgram()` ile faz sayısı veya faz sırası farklı bir programa geçildiğinde faz indeksi sıfırlanabilir; bu da sarı fazın atlanmasına ve kavşak içinde çarpışmalara neden olabilir. Bu riskin önüne geçmek için planlar her kavşakta aynı faz sayısı (`4`), aynı faz sırası ve aynı `state` dizgeleriyle (`K1`: 14 bağlantı, `K2`: 10 bağlantı, `K3`: 9 bağlantı) yazılmış, `6 sn`'lik sarı fazlar hiçbir planda kısaltılmamıştır.

Planlar `sumo/network/test_signal_plans.py` ile test edilmiş ve `5/5` test başarıyla geçmiştir. Testlerde `S1_seed42` açılışında (`t=0`) üç kavşakta da `PLAN_FIXED`'in aktif olduğu; `S2_seed42` ve `S3_seed42` üzerinde yeşil ve sarı faz anlarında yapılan `PLAN_LOW → PLAN_MEDIUM → PLAN_HIGH_MAIN → PLAN_HIGH_SIDE → PLAN_FIXED` geçişlerinin geçerli faz indeksinde (`0..3`) ve `0` hata, `0` çarpışma, `0` teleport ile gerçekleştiği; `S3_seed42`'de `t=300 sn` sonrasında devreye giren şerit kapanmasının (`S3_disruption.add.xml`) `tls_plans.add.xml` ile çakışmadan çalıştığı doğrulanmıştır. Seed 42 ile `250–850 sn` aralığında yapılan yön etkinliği kontrolünde `S2`'de `PLAN_HIGH_MAIN` ana arter kuyruğunu `17.12`'den `5.14` araca (`%70.0` azalma), `S3`'te ise `PLAN_HIGH_SIDE` yan yol kuyruğunu `7.16`'dan `2.74` araca (`%61.7` azalma) indirmiştir.

### 4.2. Eşik, Hysteresis, Ardışık Pencere ve Cooldown Mekanizması
Karar servisinde (`decision_service/`) eşik veya plan adı sabit kodlanmamış, tüm parametreler `configs/thresholds.yaml` ve `configs/topics.yaml` dosyalarından okunmuştur (Tablo 9).

**Tablo 9:** `configs/thresholds.yaml` pencereleme, kontrol ve hysteresis eşik parametreleri.

| Kategori | Parametre | Değer | Açıklama |
|---|---|---|---|
| Pencereleme | `window.size_sim_s` | `10` sn | Olay zamanı (`sim_time`) tumbling pencere boyutu |
| Pencereleme | `window.watermark_sim_s` | `5` sn | Spark Structured Streaming geç olay eşiği |
| Karar Kararlılığı | `window.consecutive_windows_up` | `3` pencere | Yukarı seviye geçişi için gereken ardışık pencere sayısı |
| Karar Kararlılığı | `window.consecutive_windows_down` | `2` pencere | Hysteresis alt bandında aşağı geçiş için ardışık pencere sayısı |
| Kontrol | `control.cooldown_sim_s` | `40` sn | Plan değişiklikleri arası minimum simülasyon süresi |
| Kontrol | `control.sync_mode` | `true` | Pencere sınırında deterministik komut bekleme modu |
| Kontrol | `control.command_wait_ms` | `2000` ms | `SYNC_MODE=true` iken komut bekleme üst sınırı |
| `HIGH` Girişi | `thresholds.high_enter` | `queue_sum >= 12.0` veya `occupancy_pct >= 65.0` veya `avg_speed_mps <= 5.0` | Yüksek yoğunluk tetikleme eşikleri |
| `HIGH` Çıkışı | `thresholds.high_exit` | `queue_sum <= 7.0` ve `occupancy_pct <= 45.0` | Yüksek yoğunluktan düşüş hysteresis alt bandı |
| `MEDIUM` Girişi | `thresholds.medium_enter` | `queue_sum >= 6.0` veya `occupancy_pct >= 35.0` | Orta yoğunluk tetikleme eşikleri |
| `MEDIUM` Çıkışı | `thresholds.medium_exit` | `queue_sum <= 3.0` ve `occupancy_pct <= 20.0` | Düşük yoğunluğa iniş hysteresis alt bandı |

`decision_service/decision_engine.py` içindeki `ThresholdDecisionEngine` sınıfı her `(run_id, junction_id)` çifti için ayrı bir durum (`JunctionState`) tutmaktadır; böylece `K1`, `K2`, `K3` kavşakları ve ardışık deney koşumları birbirini etkilememektedir. `control_mode == "fixed"` olan akışlarda kontrol komutu üretilmemektedir.

Seviye geçişlerinde hysteresis uygulanmaktadır. `HIGH` seviyesindeki bir kavşakta metrikler `high_exit` ile `high_enter` arasındaki bantta (`7.0 < total_queue < 12.0`) kaldığı sürece seviye korunmakta, `MEDIUM` seviyesinde de `medium_exit` ile `medium_enter` arasındaki bantta seviye düşürülmemektedir. Araç bulunmayan ya da çok seyrek araç bulunan pencerelerde düşük hız değerinin yanlışlıkla `HIGH` tetiklemesini önlemek için `avg_speed_mps <= 5.0` koşulu yalnızca trafik varlığı doğrulandığında (`record_count > 0` ve `total_queue >= 3.0` veya `avg_occupancy_pct >= 20.0`) dikkate alınmaktadır.

Anlık dalgalanmaların plan değişikliğine yol açmaması için yukarı yönlü geçişlerde ardışık `3`, aşağı yönlü geçişlerde ardışık `2` pencerede koşulun sağlanması aranmaktadır. İki plan değişikliği arasında, duvar saati yerine pencere bitiş zamanı (`window_end_sim_s`) esas alınarak `40 sn` cooldown uygulanmaktadır. `HIGH` seviyesinde plan seçimi kuyrukların yönüne göre yapılır: `main_queue_sum >= side_queue_sum` ise `PLAN_HIGH_MAIN`, `side_queue_sum > main_queue_sum` ise `PLAN_HIGH_SIDE` seçilir. `HIGH` seviyesindeyken baskın yön değişirse aynı ardışık pencere ve cooldown kuralları altında karşı yöndeki plana geçilmektedir.

### 4.3. Deney Otomasyonu, Tekrarlanabilirlik (`SYNC_MODE`) ve Birim Doğrulamaları
18 koşum `experiments/run_experiments.py` betiği ile otomatik olarak yürütülmüştür. Betik her koşumdan (`run_id = {SENARYO}_{MOD}_seed{SEED}`) önce ilgili ClickHouse satırlarını temizlemekte, `spark` konteynerini yeni `TARGET_RUN_ID` ile `--force-recreate` (`--reset-checkpoint`) seçeneğiyle başlatmakta ve `decision_service`'in bellek içi durumunu sıfırlamaktadır. `producer` konteyneri `SIM_DURATION_S=1200`, `SIM_STEP_DELAY_MS=50`, `SYNC_MODE=true` ve `SAVE_SUMO_OUTPUTS=true` ayarlarıyla çalıştırılmaktadır. Koşum bitiminde `6 sn` beklendikten sonra `experiments/sumo_xml_parser.py`, `.tripinfo.xml`, `.queue.xml` (13 şerit filtreli, `queueing_length / 7.0 m`) ve `.summary.xml` dosyalarını ayrıştırarak sonuçları `experiments/results/summary.csv` dosyasına ve ClickHouse `traffic.experiment_summary` tablosuna yazmaktadır.

Deney modunda (`SYNC_MODE=true`) `producer`, her 10 sn'lik pencere sınırında ham olayları Kafka'ya `flush` etmekte ve `command_wait_ms = 2000 ms` üst sınırına kadar komut beklemektedir. Böylece bir kararın uygulandığı simülasyon anı o anki CPU veya ağ yükünden bağımsız hale gelmektedir. Bu bekleme nedeniyle `fixed` koşumlar ~`69 sn`, `adaptive` koşumlar ~`306 sn` sürmüş; 18 koşumun toplam süresi `55 dk 59 sn` olmuştur. Canlı demo modunda (`SYNC_MODE=false`) ise pencere sınırında bekleme yapılmamakta ve simülasyon `SIM_STEP_DELAY_MS=300–500 ms` ile kesintisiz ilerlemektedir.

Yazılım bileşenleri birim ve entegrasyon testleriyle doğrulanmıştır. `decision_service/test_decision_service.py` (`8/8`), `producer/test_producer.py` (`14/14`; gerçek SUMO ile S2/S3 kapalı çevrim ve 15/15 şema doğrulaması dahil), `sumo/network/test_signal_plans.py` (`5/5`) ve `experiments/test_xml_parser.py` (`7/7`) testlerinin tamamı hatasız geçmiştir.

---

## 5. Deneysel Trafik Performansı Sonuçları (18 Deney)

### 5.1. Değerlendirme Metrikleri ve Yüzde İyileşme Formülleri
Her senaryo için 3 tohum (`42`, `100`, `2026`) üzerinden ortalama ve standart sapma (*n* = 3) hesaplanmıştır. Kullanılan 6 trafik metriği ve bunların SUMO'daki kaynakları Tablo 10'da verilmiştir.

**Tablo 10:** Trafik performansı değerlendirme metrikleri ve SUMO veri kaynakları.

| Metrik | Birim | SUMO Kaynağı / Hesaplama | İyileşme Yönü |
|---|---|---|---|
| Ortalama bekleme süresi | sn | `--tripinfo-output` → `waitingTime` ortalaması | Düşük iyi |
| Ortalama / maks. kuyruk uzunluğu | araç (veya m) | `--queue-output` (13 şerit, `queueing_length / 7.0 m`) | Düşük iyi |
| Ortalama seyahat süresi | sn | `--tripinfo-output` → `duration` ortalaması | Düşük iyi |
| Trafik akışı (Throughput) | araç/saat | 1200 sn'de tamamlanan araç sayısı × 3 | Yüksek iyi |
| Ortalama hız | m/s | `--tripinfo-output` → `routeLength / duration` ortalaması | Yüksek iyi |
| Ortalama duruş sayısı | adet/araç | `--tripinfo-output` → `waitingCount` ortalaması | Düşük iyi |

Yüzde iyileşme metriğin yönü dikkate alınarak hesaplanmış olup pozitif değerler adaptif kontrol lehine iyileşmeyi göstermektedir. Bekleme süresi, kuyruk, seyahat süresi ve duruş sayısı gibi düşük olması istenen metrikler için `İyileşme (%) = ((Sabit - Adaptif) / Sabit) × 100`, throughput ve ortalama hız gibi yüksek olması istenen metrikler için ise `İyileşme (%) = ((Adaptif - Sabit) / Sabit) × 100` bağıntısı kullanılmıştır.

### 5.2. Senaryo Bazlı Karşılaştırma Tabloları (3 Seed: 42, 100, 2026)
Tablo 11–13'teki değerler `experiments/results/summary.csv` dosyasındaki 18 koşumdan hesaplanmıştır. Koşumların hiçbirinde teleport veya çarpışma görülmemiş, akış sürekliliği tüm koşumlarda `%99.17` (`357 / 360` pencere) olarak ölçülmüştür.

**Tablo 11:** S1 (Normal Trafik, Baz Senaryo — Adaptif Karar Sayısı: `2, 0, 2`) karşılaştırma sonuçları.

| Metrik | Sabit Zamanlı (Ort. ± Std) | Adaptif Kontrol (Ort. ± Std) | İyileşme (%) |
|---|---:|---:|---:|
| Ortalama bekleme süresi (sn) | `29.70 ± 0.99` | `29.72 ± 0.96` | `-0.07%` |
| Ortalama kuyruk (araç) | `1.63 ± 0.08` | `1.62 ± 0.07` | `+0.39%` |
| Maksimum kuyruk (araç) | `10.19 ± 1.25` | `11.76 ± 3.98` | `-15.46%` |
| Ortalama seyahat süresi (sn) | `128.68 ± 2.16` | `128.84 ± 2.17` | `-0.12%` |
| Throughput (araç/saat) | `577.0 ± 45.5` | `578.0 ± 45.8` | `+0.17%` |
| Ortalama hız (m/s) | `10.67 ± 0.16` | `10.67 ± 0.16` | `+0.01%` |
| Ortalama duruş sayısı | `1.22 ± 0.04` | `1.25 ± 0.08` | `-1.91%` |

**Tablo 12:** S2 (Yüksek Yoğunluk, 250–850 sn Ana Yön Talep Artışı — Adaptif Karar Sayısı: `9, 8, 11`) karşılaştırma sonuçları.

| Metrik | Sabit Zamanlı (Ort. ± Std) | Adaptif Kontrol (Ort. ± Std) | İyileşme (%) |
|---|---:|---:|---:|
| Ortalama bekleme süresi (sn) | `56.17 ± 5.20` | **`34.64 ± 2.09`** | **`+38.33%`** |
| Ortalama kuyruk (araç) | `5.43 ± 0.33` | **`3.70 ± 0.28`** | **`+31.94%`** |
| Maksimum kuyruk (araç) | `29.35 ± 0.30` | **`27.50 ± 2.74`** | **`+6.31%`** |
| Ortalama seyahat süresi (sn) | `183.71 ± 9.76` | **`160.08 ± 6.79`** | **`+12.86%`** |
| Throughput (araç/saat) | `1144.0 ± 44.9` | **`1153.0 ± 51.7`** | **`+0.79%`** |
| Ortalama hız (m/s) | `8.77 ± 0.30` | **`9.75 ± 0.27`** | **`+11.16%`** |
| Ortalama duruş sayısı | `1.99 ± 0.17` | **`1.70 ± 0.15`** | **`+14.80%`** |

**Tablo 13:** S3 (Bozulma Senaryosu, 250–850 sn Yan Yol Yoğunluğu + 300–800 sn K2 Şerit Kapanması — Adaptif Karar Sayısı: `11, 16, 10`) karşılaştırma sonuçları.

| Metrik | Sabit Zamanlı (Ort. ± Std) | Adaptif Kontrol (Ort. ± Std) | İyileşme (%) |
|---|---:|---:|---:|
| Ortalama bekleme süresi (sn) | `31.19 ± 2.35` | `31.93 ± 3.20` | `-2.36%` |
| Ortalama kuyruk (araç) | `4.35 ± 0.50` | **`4.15 ± 0.44`** | **`+4.59%`** |
| Maksimum kuyruk (araç) | `21.72 ± 1.14` | `23.53 ± 1.21` | `-8.35%` |
| Ortalama seyahat süresi (sn) | `124.96 ± 3.34` | `127.81 ± 5.38` | `-2.28%` |
| Throughput (araç/saat) | `1433.0 ± 57.7` | **`1448.0 ± 66.1`** | **`+1.05%`** |
| Ortalama hız (m/s) | `9.49 ± 0.32` | `9.29 ± 0.37` | `-2.10%` |
| Ortalama duruş sayısı | `1.25 ± 0.09` | `1.47 ± 0.10` | `-17.39%` |

### 5.3. Karşılaştırmalı Grafikler ve Zaman Serisi Analizi
Senaryo bazlı ortalama değerler Şekil 2'de, yön dikkate alınarak hesaplanan yüzde iyileşmeler ise Şekil 3'te gösterilmiştir.

![Senaryo Bazlı Trafik Performansı Karşılaştırması](../analysis/outputs/figures/01_scenario_bar_comparison.png)
*Şekil 2: S1, S2 ve S3 senaryolarında sabit zamanlı ve adaptif kontrolün 3-seed ortalama trafik performansı karşılaştırması.*

![Adaptif Kontrolün Yön-Duyarlı Yüzde İyileşmesi](../analysis/outputs/figures/02_improvement_summary.png)
*Şekil 3: Adaptif kontrolün sabit zamanlı referansa göre yön-duyarlı yüzde iyileşme özeti.*

Şekil 4'teki `S2` (`seed=42`) zaman serisinde, 250–850 sn arasındaki zirve talep sırasında sabit zamanlı kontrolde koridor toplam kuyruğunun `60+` araca kadar yükseldiği görülmektedir. Adaptif kontrolde `K2` ve `K3` üzerinde devreye giren `PLAN_HIGH_MAIN` geçişleri bu tepeleri belirgin şekilde düşürmüştür.

![S2 Ana Yön Yoğunluğu Kuyruk Zaman Serisi ve Plan Değişimleri](../analysis/outputs/figures/03_s2_queue_timeseries.png)
*Şekil 4: S2 (`seed=42`) senaryosunda sabit ve adaptif kuyruk zaman serisi ile gerçekleşen plan geçişleri.*

`S3` (`seed=42`) için Şekil 5'te yan yol yoğunluğu (250–850 sn) ile K2 doğu ana yaklaşımındaki şerit kapanması (300–800 sn) birlikte izlenebilmektedir. Bu koşullarda adaptif kontrol `PLAN_HIGH_MAIN` ile `PLAN_HIGH_SIDE` arasında geçiş yapmış; ana yön kuyruğu `2.65`'ten `2.14` araca inmiş, genel ortalama kuyruk `%4.59` azalmış ve toplam araç akışı `%1.05` artmıştır.

![S3 Bozulma Senaryosu Kuyruk Zaman Serisi ve Şerit Kapanması](../analysis/outputs/figures/04_s3_queue_timeseries.png)
*Şekil 5: S3 (`seed=42`) bozulma senaryosunda kuyruk zaman serisi, şerit kapanma penceresi ve adaptif plan geçişleri.*

### 5.4. Trafik Bulgularının Değerlendirilmesi
`S1` senaryosunda talep düşük ve dengeli olduğundan, ardışık pencere ve hysteresis kuralları sistemin gereksiz plan değişikliği yapmasını engellemiş; 1200 sn boyunca tohum başına yalnızca `2, 0, 2` karar üretilmiştir. Ortalama bekleme süresi (`-0.07%`), seyahat süresi (`-0.12%`), hız (`+0.01%`) ve kuyruk (`+0.39%`) sabit zamanlı kontrolle neredeyse aynı kalmıştır. Maksimum kuyruktaki `10.19 → 11.76` araçlık artış (`-15.46%`), `seed=2026` koşumunda kısa süreli bir yoğunluk artışı sırasında plan geçişinin gecikmesinden kaynaklanmış ve ortalama değerleri etkilememiştir.

`S2` senaryosunda adaptif kontrol her üç tohumda da (`9, 8, 11` karar) `PLAN_HIGH_MAIN` planını zamanında devreye almış ve 7 metriğin tamamında iyileşme sağlamıştır. Ortalama bekleme süresi `56.17`'den `34.64 sn`'ye (**`%38.33`**), ortalama kuyruk `5.43`'ten `3.70` araca (**`%31.94`**; ana yönde `5.12 → 3.33` araç) düşmüştür. Duruş sayısında **`%14.80`**, seyahat süresinde **`%12.86`** azalma, ortalama hızda ise **`%11.16`** artış elde edilmiştir. Bekleme süresinin standart sapmasının `5.20 sn`'den `2.09 sn`'ye inmesi, sonuçların farklı tohumlar arasında daha tutarlı hale geldiğine işaret etmektedir.

`S3` senaryosunda yan yollardaki yoğun katılım (250–850 sn) ile K2 doğu yaklaşımındaki şerit kapanması (300–800 sn) aynı zaman dilimine denk gelmektedir. Adaptif kontrol (`11, 16, 10` karar) toplam ortalama kuyruğu `4.35`'ten `4.15` araca (**`%4.59`**), ana yön ortalama kuyruğunu `2.65`'ten `2.14` araca düşürmüş ve throughput'u `1433`'ten `1448 araç/saat`'e (**`%1.05`**) çıkarmıştır. Buna karşın iki yönün aynı anda doygunluğa ulaştığı aralıklarda ardışık pencere onayı, cooldown ve sabit eşikler nedeniyle yan yol kuyruğu `1.71`'den `2.02` araca yükselmiş; ortalama bekleme süresinde `-2.36%`, duruş sayısında ise `-17.39%` oranında kötüleşme görülmüştür.

---

## 6. Sistem Performansı, Gecikme, Süreklilik ve Canlı İzleme

### 6.1. Uçtan Uca Gecikme, Katman Kırılımı ve Pencere Kapanma Gecikmesi
18 koşumda gerçekleşen **69 adaptif plan değişikliğine** ait gecikme değerleri ClickHouse `traffic.system_latency` ve `traffic.junction_metrics` tablolarından elde edilmiş ve Tablo 14 ile Tablo 15'te sunulmuştur.

**Tablo 14:** 69 adaptif plan değişikliği üzerinden uçtan uca gecikme ve katman kırılımı.

| Sistem Metriği | Ölçülen Değer | Formül / Açıklama |
|---|---:|---|
| Toplam Koşum / Toplam Adaptif Karar | `18` koşum / `69` karar | `0` teleport, `0` çarpışma |
| Uçtan Uca Gecikme — Ort. / p50 / p95 / Maks. | `4163.0` / `4218.0` / `4786.0` / `5271` ms | `applied_ts_ms - max_event_ts_ms` |
| Spark + Pencere Kapanma (5 sn Watermark dahil) | `4037.0 ms` (%97.0) | `spark_ts_ms - max_event_ts_ms` |
| Karar Servisi (`decision_service`) | `40.1 ms` (%1.0) | `decision_ts_ms - spark_ts_ms` |
| TraCI Uygulama (`command_applier` + `setProgram`) | `85.9 ms` (%2.1) | `applied_ts_ms - decision_ts_ms` |
| **Pencere Sonrası Aktif Kontrol (Karar + TraCI)** | **`126.0 ms` (%3.0)** | Watermark beklemesi hariç gerçek zamanlı tepki süresi |

**Tablo 15:** ClickHouse'a yazılan tüm 6426 pencere üzerinden mod bazlı pencere kapanma gecikmesi.

| Kontrol Modu | Toplam Pencere | Ort. Kapanma (ms) | p50 (ms) | p95 (ms) | Maks. (ms) | Teknik Açıklama |
|---|---:|---:|---:|---:|---:|---|
| `fixed` (9 koşum) | `3213` | `2059.3` | `2066` | `2512` | `3014` | 5 sn simülasyon watermark'ı + 1 sn Spark trigger (`50 ms/adım` hızda) |
| `adaptive` (9 koşum) | `3213` | `4055.8` | `4071` | `4444` | `4944` | `SYNC_MODE=true` pencere sınırındaki `2000 ms` bekleme duvar saati farkına eklenir |

![Uçtan Uca Gecikme Dağılımı ve Katman Bazlı Kırılım](../analysis/outputs/figures/05_latency_breakdown.png)
*Şekil 6: Uçtan uca gecikme dağılımı ve Spark / Karar Servisi / TraCI katman kırılımı.*

Şekil 6'dan görüldüğü üzere uçtan uca gecikmenin **%97.0**'lık kısmı (`4037.0 ms`), geç gelen olayları tolere etmek için tanımlanan 5 sn'lik Spark watermark beklemesinden kaynaklanmaktadır. Pencere kapandıktan sonra Kafka → Karar Servisi (`40.1 ms`) → Kafka → TraCI `setProgram()` (`85.9 ms`) zinciri ortalama **`126.0 ms`** içinde tamamlanmaktadır.

### 6.2. Akış Sürekliliği ve İşlenen Kayıt Hızı (Throughput)
18 koşumun tamamında her kavşak için `119 / 120` pencere, toplamda ise `357 / 360` pencere (**`%99.17`**) ClickHouse `traffic.junction_metrics` tablosuna kayıpsız yazılmış ve `>= %99` hedefi tüm koşumlarda karşılanmıştır. Eksik olan tek pencere son pencere (`[1190, 1200)`) olup simülasyon `t=1200 sn`'de sona erdiğinden, watermark'ın kapanması için gereken `t >= 1205 sn` olayı oluşmamaktadır. Ara pencerelerde herhangi bir kayıp yaşanmamıştır.

Duvar saatine göre işlenen kayıt hızı sabit zamanlı modda ortalama **`231.9 ± 0.7 kayıt/sn`**, adaptif modda ise pencere başına 2 sn'lik bekleme nedeniyle **`51.5 ± 0.4 kayıt/sn`** olarak ölçülmüştür. Simülasyon zamanına göre her iki modda da tam `13.0 kayıt/sim-sn` (13 şerit/sn) işlenmektedir (Şekil 7).

![18 Koşumda Akış Sürekliliği ve Spark İşleme Hızı](../analysis/outputs/figures/06_continuity_and_throughput.png)
*Şekil 7: 18 deney koşumunda akış sürekliliği yüzdesi ve Spark işlenen kayıt hızı.*

### 6.3. Grafana 5 Bloklu Canlı İzleme Paneli
Grafana (`grafana/grafana:11.2.0`, `384m`, `http://localhost:3000`), `grafana/provisioning/datasources/clickhouse.yaml` (`uid: clickhouse-traffic`, Native port `9000`) ve `grafana/provisioning/dashboards/traffic.json` dosyaları sayesinde kurulumdan sonra elle ayar yapılmasına gerek kalmadan açılmaktadır. Panelde `$run_id` ve `$junction` (`K1`/`K2`/`K3`) filtreleri ile 5 sn'lik otomatik yenileme bulunmaktadır. Panel beş bloktan oluşmaktadır: renk kodlu kavşak durumu kartları (`LOW`/`MEDIUM`/`HIGH`), aktif sinyal planı tablosu, `main` ve `side` yaklaşımları için kuyruk, bekleme, hız ve doluluk zaman serileri, plan değişikliklerinin zaman çizelgesi ve uçtan uca gecikme kırılımı ile işlenen kayıt hızı. Şekil 8 ve Şekil 9, `S2_adaptive_seed42` koşumu ve `K3` kavşağı seçiliyken alınan ekran görüntüleridir.

![Canlı Grafana Paneli — Blok 1–3: Kavşak Durumu, Aktif Plan ve Kuyruk/Bekleme](figures/grafana_dashboard_top.png)
*Şekil 8: Canlı Grafana paneli üst bölümü (Blok 1–3: kavşak durumu, aktif sinyal planı ve kuyruk/bekleme metrikleri).*

![Canlı Grafana Paneli — Blok 4–5: Sinyal Planı Değişiklikleri ve Sistem Performansı](figures/grafana_dashboard_bottom.png)
*Şekil 9: Canlı Grafana paneli alt bölümü (Blok 4–5: sinyal planı değişiklikleri ve sistem performans/gecikme panelleri).*

---

## 7. Genel Tartışma, Kısıtlar ve Gelecek Çalışmalar

### 7.1. Temel Bulguların Değerlendirilmesi
Elde edilen sonuçlar, eşik tabanlı adaptif kontrolün en büyük katkıyı tek yönde baskın bir talep artışı olduğunda sağladığını göstermektedir. `S2` senaryosunda bekleme süresi `%38.33`, ortalama kuyruk `%31.94`, duruş sayısı `%14.80` ve seyahat süresi `%12.86` azalmış, ortalama hız ise `%11.16` artmıştır. Bekleme süresinin standart sapmasının `5.20 sn`'den `2.09 sn`'ye düşmesi, sistemin farklı trafik profillerinde daha tutarlı davrandığını da ortaya koymaktadır.

Düşük talepli `S1` senaryosunda ardışık pencere onayı, hysteresis bantları ve `40 sn` cooldown sayesinde yalnızca `2, 0, 2` karar üretilmiş ve sabit zamanlı kontrolün performansı korunmuştur (bekleme `-0.07%`, kuyruk `+0.39%`). Kontrol kurallarının sakin trafikte gereksiz salınıma yol açmadığı bu sonuçtan anlaşılmaktadır.

`S3` senaryosu ise yöntemin sınırlarını göstermiştir. Yan yolların aşırı yüklendiği ve K2'de aynı anda şerit kapandığı koşullarda toplam ortalama kuyruk (`+%4.59`) ve throughput (`+%1.05`) iyileşmiş, ancak bir yöne uzun yeşil verildiğinde diğer yönde duruş sayısı (`-%17.39`) ve bekleme süresi (`-%2.36`) artmıştır. Kapasitenin fiziksel olarak yarıya indiği durumlarda yerel eşik kurallarının yönler arasında bir ödünleşime yol açtığı görülmektedir.

Altyapı tarafında 8 servis ~`2.46 GB` canlı bellekle standart bir dizüstü bilgisayarda kararlı biçimde çalışmıştır. Ölçülen `%99.17` akış sürekliliği ve watermark hariç `126.0 ms` aktif kontrol gecikmesi, veri hattının kapalı çevrim sinyal kontrolü için yeterli hızda çalıştığını göstermektedir.

### 7.2. Kısıtlar ve Gelecek Çalışmalar
Mevcut karar motoru `K1`, `K2` ve `K3` kavşaklarını birbirinden bağımsız olarak değerlendirmektedir. Komşu kavşaklar arasında faz kayması (*green-wave offset*) koordinasyonunun eklenmesi, özellikle `S3` gibi bozulma senaryolarında duruş sayısını azaltabilir. Öte yandan `5 sn`'lik watermark geç olaylara karşı güvenlik sağlarken uçtan uca süreyi ~`4.16 sn`'ye çıkarmaktadır; düşük gecikmeli sensör altyapısına sahip saha uygulamalarında `watermark_sim_s` değerinin `2–3 sn` aralığına çekilmesiyle tepki süresi kısaltılabilir. Son olarak, Kafka sözleşmelerinin modüler yapısı sayesinde yalnızca `producer` katmanı değiştirilerek SUMO yerine gerçek loop dedektörü veya kamera tabanlı araç sayım verileri mevcut Spark–Karar–ClickHouse–Grafana hattına bağlanabilir.
