# Proje Raporu — Bölüm A: Yol Ağı, Senaryolar, Sinyal Kontrolü ve Trafik Analizi

**Proje:** Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

---

## 1. Problem Tanımı, Motivasyon ve Kapsam Sınırları

### 1.1. Problem Tanımı ve Motivasyon
Kentsel ana arterlerde yaygın olarak kullanılan sabit zamanlı (*fixed-time*) trafik sinyal kontrolörleri, önceden belirlenmiş yeşil ve çevrim süreleriyle çalışır. Bu yaklaşım, trafik talebinin gün içi saatlere göre dengeli seyrettiği normal koşullarda yeterli performans sunabilse de iki kritik durumda ciddi verimsizlik oluşturur:

1. **Yönlü ani talep artışları:** Ana arter boyunca kısa sürede yükselen trafik hacmi, sabit yeşil sürelerinin kapasitesini aşarak kavşak girişlerinde hızla büyüyen kuyruklara, yüksek bekleme sürelerine ve koridor boyunca yayılan tıkanmalara yol açar.
2. **Yerel kapasite bozulmaları ve yan yol yığılmaları:** Bir şerit kapanması ya da yan yollardan gelen beklenmedik yoğun katılım, sabit zamanlı planların dengesini bozar ve ilgili yaklaşımda uzun gecikmelere neden olur.

Bu çalışmanın temel motivasyonu, gerçek bir kentsel yol koridorunda çalışan mikroskobik trafik simülasyonundan (SUMO) saniye bazında akan şerit verilerini gerçek zamanlı bir büyük veri hattı üzerinden işleyerek (**SUMO/TraCI → Apache Kafka → Apache Spark Structured Streaming → Eşik Tabanlı Karar Servisi → TraCI Geri Besleme**) kapalı çevrim adaptif sinyal kontrolü gerçekleştirmektir. Böylece kavşaklardaki yoğunluk değişimleri 10 saniyelik simülasyon zamanı pencerelerinde izlenir, kuyruk ve doluluk eşiklerine göre sinyal planları dinamik olarak güncellenir ve sabit zamanlı kontrolle aynı başlangıç koşulları altında nicel olarak karşılaştırılır.

### 1.2. Mimari Katman Ayrımı ve Kapsam Sınırları
Sistem tasarımında iki temel mühendislik ilkesi kesin olarak korunmuştur:

- **Zorunlu katman ayrımı:** Spark Structured Streaming katmanı yalnızca olay zamanı (`sim_time`) tabanlı pencereleme ve kavşak bazlı metrik toplulaştırma (analiz) yapar. Spark içinde karar mantığı, eşik değerlendirmesi veya TraCI kontrol çağrısı yer almaz. Karar mantığı bağımsız bir karar servisi (`decision_service/`) içinde, sinyal planı uygulaması ise SUMO/TraCI köprüsü (`producer/`) içinde izole edilmiştir; servisler yalnızca ortak Kafka sözleşmeleri (`configs/topics.yaml`, `configs/schemas.json`) üzerinden haberleşir.
- **Kapsam sınırları:** Proje gereksinimleri doğrultusunda makine öğrenmesi / pekiştirmeli öğrenme tabanlı yöntemler (ör. MADQN, QMIX, MAPPO) ve $\text{CO}_2$ emisyon modellemesi kapsam dışında bırakılmıştır. Sistem, deterministik, izlenebilir ve akademik olarak tekrarlanabilir **eşik tabanlı (hysteresis + ardışık pencere + cooldown)** kapalı çevrim kontrol yaklaşımına dayanır.

---

## 2. Çalışma Alanı, Konum ve K1–K3 Kavşak Yapısı

### 2.1. Seçilen Kentsel Koridor ve Harita Kaynağı
Çalışma alanı olarak **Antalya / Alanya Merkez** bölgesinde doğu–batı ekseninde uzanan **25 Metrelik Yol — Şevket Tokuş Caddesi** ana arteri (batı devamında Yunus Emre Caddesi, doğu devamında Hasan Akçalıoğlu Caddesi) seçilmiştir. Bu koridorun seçilme gerekçeleri:

- Gerçek bir kentsel ana arter üzerinde birbirine doğrudan bağlı **3 ardışık sinyalize kavşak** içermesi,
- Ana arter (`main`) ve dik kesen yan yollar (`side`) arasında belirgin geometrik ve işlevsel ayrım bulunması,
- Kavşaklar arası mesafelerin (~723 m ve ~265 m) koridor içi kuyruk oluşumu ve dalga yayılımını gözlemlemeye uygun olmasıdır.

Harita verisi **OpenStreetMap API v0.6** (`https://api.openstreetmap.org/api/0.6/map`) üzerinden çekilmiş ve aşağıdaki coğrafi sınırlarla SUMO ağına dönüştürülmüştür:

| Parametre | Değer |
|---|---|
| Bölge / Ana Arter | Antalya / Alanya Merkez — 25 Metrelik Yol (Şevket Tokuş Caddesi) |
| Harita Kaynağı | OpenStreetMap (OSM) API v0.6 |
| Ham OSM Sınır Kutusu (Bounding Box) | `min_lon=31.9880`, `min_lat=36.5410`, `max_lon=32.0120`, `max_lat=36.5520` |
| SUMO Koridor Kırpma Sınırları | `31.9920, 36.5458, 32.0085, 36.5502` |
| Projeksiyon (`corridor.net.xml`) | UTM Zone 36N (`+proj=utm +zone=36 +ellps=WGS84 +datum=WGS84 +units=m +no_defs`) |
| Dönüştürülmüş Ağ Sınırları (`convBoundary`) | `0.00, 0.00, 1702.27, 679.96` (m) |
| Ağ Büyüklüğü | `471` kenar (edge), `199` düğüm (junction), `3` trafik ışığı (`K1`, `K2`, `K3`) |

### 2.2. K1–K3 Kavşak Dizilimi ve Şerit Eşleme Tablosu (`lane_map.json`)
Koridor üzerindeki üç ardışık kavşak, batıdan doğuya doğru `K1`, `K2` ve `K3` olarak standartlaştırılmıştır. `K1 ↔ K2` (~723 m kuş uçuşu) ve `K2 ↔ K3` (~265 m kuş uçuşu) arasında çift yönlü kesintisiz araç bağlantısı doğrulanmıştır. `sumo/network/lane_map.json` dosyasındaki toplam **13 izlenen giriş şeridi** (`9 main`, `4 side`) aşağıda listelenmiştir:

| Kavşak | Kesişen Caddeler | Koordinat (`lat, lon`) | SUMO XY (m) | `main` Giriş Şeritleri | `side` Giriş Şeritleri | Toplam Şerit |
|---|---|---|---|---|---|---:|
| **K1** | Şevket Tokuş Cad. / Yunus Emre Cad. × Stad Cad. | `36.547276, 31.994866` | `(331.52, 272.24)` | `187029079#16_0`, `187029079#16_1`, `73067810#7_0`, `73067810#7_1` (**4**) | `1575184032#10_0` (**1**) | **5** |
| **K2** | Şevket Tokuş Cad. × Yayla Yolu Cad. | `36.547183, 32.002927` | `(1054.29, 254.51)` | `187029079#4_0`, `187029079#4_1`, `72037277#7_0` (**3**) | `71906036#9_0`, `71906036#9_1` (**2**) | **5** |
| **K3** | Şevket Tokuş Cad. / Hasan Akçalıoğlu Cad. × Hacet Cad. | `36.547361, 32.005956` | `(1319.26, 265.67)` | `72037277#12_0`, `904454958#0_0` (**2**) | `37136413#9_0` (**1**) | **3** |
| **Toplam** | **3 Bağlantılı Sinyalize Kavşak** | — | — | **9 `main` şeridi** | **4 `side` şeridi** | **13** |

---

## 3. OSM → SUMO Dönüşüm Süreci ve Kullanılan Araç Sürümleri

### 3.1. `netconvert` Dönüşümü ve Ağ Doğrulaması
Ham OSM haritası (`sumo/network/map.osm`), Eclipse SUMO `netconvert` aracı ile aşağıdaki parametreler kullanılarak dönüştürülmüştür:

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

Dönüşüm sonrasında aşağıdaki temizlik ve doğrulama adımları uygulanmıştır:
- **Düğüm/kavşak birleştirme ve temizlik:** `--junctions.join --junctions.join-dist 25` ve `--tls.join` ile bölünmüş arterdeki yakın kavşak düğümleri tekil sinyalize kavşaklar halinde birleştirilmiş, `--keep-edges.by-vclass passenger` ve `--remove-edges.isolated` ile yaya/bisiklet ve kopuk kenarlar temizlenmiştir.
- **Kimlik standartlaştırma:** Ağ plain-XML dosyalarına çıkarılarak 3 sinyalize kavşağın hem `junction` hem de `tlLogic` kimlikleri orijinal OSM cluster ID'lerinden `K1`, `K2`, `K3` olarak standartlaştırılmış ve `netconvert` ile yeniden derlenerek `sumo/network/corridor.net.xml` üretilmiştir.
- **Faz çakışması ve yükleme doğrulaması:** `corridor.net.xml` ağı SUMO ile sıfır hata ile yüklenmiş; her kavşakta `<request foes="..."/>` matrisi üzerinden aynı fazda çakışan iki harekete eşzamanlı öncelikli yeşil (`G`) verilmediği (0 çakışma) ve `K1 ↔ K2 ↔ K3` arasında çift yönlü kesintisiz yol bulunduğu doğrulanmıştır.

### 3.2. Kullanılan Araç ve Kütüphane Sürümleri
Sistemin konteyner ve yerel geliştirme ortamlarında kullanılan tüm araç ve kütüphane sürümleri aşağıdadır (şema doğrulama işlemleri harici bir paket yerine `configs/schemas.json` tabanlı hafif özel Python doğrulayıcılarıyla gerçekleştirilmiştir):

| Bileşen / Paket | Sürüm | Kullanım Yeri |
|---|---|---|
| Harita Verisi | OpenStreetMap API v0.6 | Gerçek yol ağı kaynağı (`Alanya`) |
| Eclipse SUMO (`eclipse-sumo`, `traci`, `sumolib`) | `1.29.0` | Mikroskobik trafik simülasyonu ve TraCI köprüsü |
| Python (Docker / Yerel `.venv`) | `3.11-slim` / `3.9.6` | `producer/` ve `decision_service/` çalışma ortamı |
| Apache Kafka (KRaft) | `3.8.0` (`apache/kafka:3.8.0`) | 4 topic'li gerçek zamanlı mesaj aracısı |
| Apache Spark / PySpark | `3.5.3` (`apache/spark:3.5.3-python3`) | 10 sn `sim_time` pencereleme ve toplulaştırma |
| Spark Kafka Bağlayıcısı | `spark-sql-kafka-0-10_2.12:3.5.3` | Spark Structured Streaming Kafka entegrasyonu |
| ClickHouse | `24.8` (`clickhouse/clickhouse-server:24.8`) | Zaman serisi metrik, karar ve gecikme depolama |
| Grafana | `11.2.0` (`grafana/grafana:11.2.0`) | Canlı izleme paneli |
| `confluent-kafka` | `2.5.3` | Producer, Spark sink ve Karar Servisi Kafka istemcisi |
| `clickhouse-connect` | `0.8.18` | Spark `foreachBatch` ve `decision_sink` HTTP yazıcısı |
| `PyYAML` | `6.0.2` | `configs/topics.yaml` ve `configs/thresholds.yaml` okuyucu |
| `python-dotenv` | `1.0.1` | `.env` ortam değişkeni yönetimi |

---

## 4. Trafik Senaryoları ve Deney Tasarımı (S1, S2, S3)

### 4.1. Deney Protokolü ve Deterministik Rota Üretimi
Sabit zamanlı (`fixed`) ve adaptif (`adaptive`) kontrol yöntemlerinin adil karşılaştırılması için her senaryo-tohum kombinasyonunda **aynı yol ağı (`corridor.net.xml`), aynı deterministik rota dosyası (`.rou.xml`), aynı simülasyon süresi (`0–1200 sn`, `step-length = 1.0 sn`) ve aynı başlangıç koşulları** kullanılmıştır.

Tüm rota dosyaları (`sumo/scenarios/{SENARYO}_seed{SEED}.rou.xml`) ve yapılandırmalar (`sumo/scenarios/{SENARYO}_seed{SEED}.sumocfg`), `sumo/scenarios/generate_scenarios.py` betiğiyle 3 bağımsız rastgele tohum (**`42`, `100`, `2026`**) için Poisson (üstel aralıklı) kalkış süreciyle üretilmiştir. Araç bileşimi `%88` binek (`car`), `%8` hafif ticari (`van`) ve `%4` otobüs (`bus`) şeklindedir.

Toplam deney matrisi: **3 senaryo (`S1`, `S2`, `S3`) × 2 kontrol modu (`fixed`, `adaptive`) × 3 tohum (`42`, `100`, `2026`) = 18 deney koşumu**.

### 4.2. Senaryo Parametreleri (Akış Oranları: araç/saat)
- **S1 — Normal Trafik (Baz Senaryo):** 0–1200 sn boyunca ana arter ve yan yollarda dengeli, akıcı baz talep. Sabit zamanlı kontrolde tüm pencerelerde `high_enter = 12.0` eşiğinin altında kalır.
- **S2 — Yüksek Yoğunluk (Ana Yön Talep Artışı):** Baz akış üzerine **250–850 sn** aralığında ana koridorun her iki yönünde (`main_WE_full: 720 araç/saat`, `main_EW_full: 780 araç/saat`) zirve talep uygulanır.
- **S3 — Bozulma Senaryosu (Yan Yol Yoğunluğu + Şerit Kapanması):** **250–850 sn** aralığında K1, K2 ve K3 yan yollarından yoğun katılım uygulanır; buna ek olarak `sumo/scenarios/S3_disruption.add.xml` dosyasında tanımlı `<rerouter>` (`closingLaneReroute`) ile **300–800 sn** aralığında K2 doğu ana yaklaşımının sağ şeridi (`187029079#4_0`) tüm araçlara (`disallow="all"`) kapatılarak kapasite yarıya düşürülür.

| Rota / Yaklaşım | S1 (0–1200 sn) | S2 Baz (0–250 / 850–1200 sn) | S2 Zirve (250–850 sn) | S3 Baz (0–250 / 850–1200 sn) | S3 Bozulma (250–850 sn) |
|---|---:|---:|---:|---:|---:|
| `main_WE_full` (K1 → K2 → K3) | 150 | 180 / 170 | **720** | 170 / 160 | 210 |
| `main_EW_full` (K3 → K2 → K1) | 165 | 200 / 185 | **780** | 190 / 180 | 270 |
| `side_K1_to_south` / `side_K1_to_east` (Stad Cad.) | 65 / 35 | 70 / 40 | 90 / 50 | 80–70 / 45–40 | **460 / 240** |
| `side_K2_to_west` / `side_K2_to_east` (Yayla Yolu) | 60 / 45 | 65 / 45 | 80 / 55 | 75–65 / 55–45 | **420 / 280** |
| `side_K3_to_east` / `side_K3_to_west` (Hacet Cad.) | 55 / 30 | 55 / 35 | 65 / 40 | 65–55 / 40–35 | **260 / 160** |
| Ek Bozulma (`S3_disruption.add.xml`) | Yok | Yok | Yok | Yok | **300–800 sn: `187029079#4_0` kapalı** |

Sabit zamanlı referans planda yapılan 9 ön doğrulama koşumunun tamamı `0 hata`, `0 gridlock` ve `0 teleport` ile tamamlanmıştır.

### 4.3. Deney Tekrarlanabilirliği (`SYNC_MODE=true`) ve Canlı Demo (`SYNC_MODE=false`)
Asenkron kapalı çevrimde bir kararın SUMO'ya kaç simülasyon saniyesi sonra uygulanacağı anlık CPU/ağ gecikmesine bağlı olarak değişebilir ve aynı tohumda farklı sonuçlar doğurabilir. Bunu önlemek için `producer/traci_producer.py` içinde iki çalışma modu desteklenir:
- **`SYNC_MODE=true` (Varsayılan Deney Modu):** Producer her 10 sn pencere sınırında ham olayları Kafka'ya `flush` eder ve `traffic.control.commands` topic'ini `command_wait_ms = 2000 ms` üst sınırına kadar yoklayarak deterministik ve tekrarlanabilir deney koşumu sağlar.
- **`SYNC_MODE=false` (Canlı Demo Modu):** Pencere sınırında bloklayıcı bekleme yapılmaz; simülasyon `SIM_STEP_DELAY_MS` hızıyla kesintisiz akar ve gelen komutlar bir sonraki adımda asenkron olarak uygulanır.
