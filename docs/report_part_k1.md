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

---

## 5. Adaptif Sinyal Planları ve Geçiş Güvenliği (`tls_plans.add.xml`)

### 5.1. K1, K2 ve K3 Sinyal Planı Süre Tablosu
`sumo/network/tls_plans.add.xml` dosyasında her üç kavşak (`K1`, `K2`, `K3`) için `configs/thresholds.yaml` ile birebir aynı kimliklere sahip 4 adaptif sinyal planı (`PLAN_LOW`, `PLAN_MEDIUM`, `PLAN_HIGH_MAIN`, `PLAN_HIGH_SIDE`) ve sabit zamanlı referans hattını koruyan `PLAN_FIXED` tanımlanmıştır.

Üç kavşağın tamamında orijinal `corridor.net.xml` ağıyla birebir aynı 4 fazlı yapı kullanılır (Faz 0: `main` yeşil, Faz 1: `main` sarı, Faz 2: `side` yeşil, Faz 3: `side` sarı; orijinal ağda tüm-kırmızı fazı bulunmadığından 0 sn'dir). SUMO, ek dosyadaki son `<tlLogic>` tanımını $t=0$ anında aktif program yaptığı için `PLAN_FIXED` her kavşakta en sona yerleştirilmiştir.

| Plan (`programID`) | Faz 0 (`main` Yeşil) | Faz 1 (`main` Sarı) | Faz 2 (`side` Yeşil) | Faz 3 (`side` Sarı) | Tüm-Kırmızı | Toplam Çevrim | Hedef Kullanım |
|---|---:|---:|---:|---:|---:|---:|---|
| **`PLAN_LOW`** | 24 sn | 6 sn | 18 sn | 6 sn | 0 sn | **54 sn** | Düşük yoğunlukta kısa çevrimle bekleme azaltma |
| **`PLAN_MEDIUM`** | 36 sn | 6 sn | 24 sn | 6 sn | 0 sn | **72 sn** | Orta yoğunlukta ana artere hafif öncelikli dengeli akış |
| **`PLAN_HIGH_MAIN`** | 60 sn | 6 sn | 16 sn | 6 sn | 0 sn | **88 sn** | Ana arter yoğunluğunda (`S2`) ana yön kapasitesini artırma |
| **`PLAN_HIGH_SIDE`** | 20 sn | 6 sn | 54 sn | 6 sn | 0 sn | **86 sn** | Yan yol yoğunluğunda (`S3`) yan yol kuyruğunu tahliye etme |
| **`PLAN_FIXED`** *(t=0 baz)* | 39 sn | 6 sn | 39 sn | 6 sn | 0 sn | **90 sn** | Sabit zamanlı referans plan (`corridor.net.xml` ile birebir) |

### 5.2. Faz Geçiş Güvenliği ve Doğrulama Sonuçları
SUMO'da `traci.trafficlight.setProgram()` çağrısı farklı faz sayısına veya farklı faz sırasına sahip bir programa geçildiğinde faz indeksini sıfırlayabilir, sarı güvenlik fazının atlanmasına ve kavşak içi çarpışmalara yol açabilir. Bu riski ortadan kaldırmak için tüm planlar her kavşakta:
- Birebir aynı faz sayısı (`4`), aynı faz sırası ve aynı sinyal durum (`state`) dizgeleriyle (`K1`: 14 bağlantı, `K2`: 10 bağlantı, `K3`: 9 bağlantı),
- Kısaltılmayan `6 sn` sarı güvenlik fazlarıyla

yazılmıştır. `sumo/network/test_signal_plans.py` otomatik doğrulama paketiyle (`5/5` test başarılı):
1. `S1_seed42` açılışında ($t=0$) her 3 kavşakta aktif planın `PLAN_FIXED` olduğu,
2. `S2_seed42` ve `S3_seed42` üzerinde yeşil ve sarı faz anlarında `PLAN_LOW → PLAN_MEDIUM → PLAN_HIGH_MAIN → PLAN_HIGH_SIDE → PLAN_FIXED` geçişlerinin geçerli faz indeksinde (`0..3`), `0` hata, `0` çarpışma ve `0` teleport ile gerçekleştiği,
3. `S3_seed42`'de `t=300 sn` sonrası şerit kapanmasının (`S3_disruption.add.xml`) `tls_plans.add.xml` ile çakışmadan birlikte çalıştığı,
4. Yön etkinliği ön kontrolünde (250–850 sn, seed 42) `S2`'de `PLAN_HIGH_MAIN`'in ana arter kuyruğunu `17.12 → 5.14` araç (`%70.0` azalma), `S3`'te `PLAN_HIGH_SIDE`'ın yan yol kuyruğunu `7.16 → 2.74` araç (`%61.7` azalma) seviyesine indirdiği doğrulanmıştır.

---

## 6. Eşik Tabanlı Karar Motoru, Hysteresis ve Cooldown Mekanizması

### 6.1. Eşik ve Kontrol Parametreleri (`configs/thresholds.yaml`)
Karar servisi (`decision_service/`) içinde hiçbir eşik veya plan adı sabit kodlanmamıştır; tüm parametreler `configs/thresholds.yaml` ve `configs/topics.yaml` dosyalarından okunur:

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

### 6.2. Durum Geçiş Mantığı ve Salınım Önleme
`decision_service/decision_engine.py` içindeki `ThresholdDecisionEngine`, her `(run_id, junction_id)` çifti için bağımsız durum (`JunctionState`) tutarak `K1`, `K2`, `K3` kavşaklarının ve ardışık deney koşumlarının birbirini etkilemesini engeller. `control_mode == "fixed"` akışlarında hiçbir kontrol komutu üretilmez.

1. **Hysteresis (Ara Bant Koruması):** Bir kavşak `HIGH` seviyesindeyken metrikler `high_exit` ile `high_enter` arasındaki ara bantta (ör. `7.0 < total_queue < 12.0`) kaldığı sürece mevcut seviye korunur; benzer şekilde `MEDIUM` seviyesinde `medium_exit` ile `medium_enter` arası ara bantta seviye düşürülmez. Bu mekanizma sınır değerlerdeki sürekli ileri-geri salınımı (*ping-pong*) önler.
2. **Boş Pencere Düşük Hız Koruması:** Araç bulunmayan veya çok seyrek pencerelerde hız metriğinin düşük/sıfır gelmesi nedeniyle yanlış `HIGH` tetiklenmesini önlemek için `avg_speed_mps <= 5.0` kuralı yalnızca trafik varlığı doğrulandığında (`record_count > 0` ve `total_queue >= 3.0` veya `avg_occupancy_pct >= 20.0`) etkinleşir.
3. **Ardışık Pencere Onayı:** Geçici anlık dalgalanmaları filtrelemek için yukarı geçişlerde (`LOW → MEDIUM`, `MEDIUM → HIGH`, `LOW → HIGH`) ardışık `3`, aşağı geçişlerde (`HIGH → MEDIUM`, `MEDIUM → LOW`) ardışık `2` pencere koşulunun sağlanması zorunludur.
4. **Simülasyon Zamanı Bazlı Cooldown:** Duvar saati yerine pencere bitiş zamanı (`window_end_sim_s`) üzerinden `cooldown_sim_s = 40 sn` uygulanır; son plan değişikliğinden itibaren 40 simülasyon saniyesi dolmadan yeni komut üretilmez.
5. **Yön Seçimi (`HIGH`):** `HIGH` seviyesine geçildiğinde `main_queue_sum >= side_queue_sum` ise `PLAN_HIGH_MAIN`, `side_queue_sum > main_queue_sum` ise `PLAN_HIGH_SIDE` seçilir. `HIGH` seviyesindeyken baskın yön tersine dönerse aynı ardışık pencere ve cooldown kurallarıyla `PLAN_HIGH_MAIN ↔ PLAN_HIGH_SIDE` geçişi yapılır.

### 6.3. Birim Test ve Kapalı Çevrim Ön Doğrulama Bulguları
- **Karar servisi birim testleri (`decision_service/test_decision_service.py`):** `8/8` test başarılı (YAML yükleme, 3 pencere yukarı / 2 pencere aşağı kuralı, hysteresis ara bant koruması, 40 sn cooldown engeli, `PLAN_HIGH_MAIN` / `PLAN_HIGH_SIDE` yön seçimi ve yön değişimi, boş pencere koruması, `(run_id, junction_id)` izolasyonu, `fixed` mod atlama ve `traffic.control.commands` 10/10 şema uyumu).
- **Producer ve gerçek SUMO kapalı çevrim testleri (`producer/test_producer.py`):** `14/14` test başarılı. `S2_seed42` (600 sn, `adaptive` + `SYNC_MODE`) kapalı çevriminde 5 canlı plan geçişi (`PLAN_HIGH_MAIN` dahil) ve `S3_seed42` (600 sn) kapalı çevriminde 8 canlı plan geçişi `0` hata, `0` çarpışma ve `0` teleport ile doğrulanmış; üretilen `traffic.control.decisions` mesajlarının 15/15 şema ve ClickHouse kolonlarıyla birebir uyumlu olduğu teyit edilmiştir.

---

## 7. Trafik Performans Sonuçları (18 Deney)

### 7.1. Değerlendirme Metrikleri ve Yüzde İyileşme Formülleri
Her senaryo için 3 tohum (`42`, `100`, `2026`) üzerinden **Ortalama ± Standart Sapma** hesaplanır ve aşağıdaki 6 trafik metriği SUMO XML çıktılarından elde edilir:

| Metrik | Birim | SUMO Kaynağı / Hesaplama | İyileşme Yönü |
|---|---|---|---|
| Ortalama bekleme süresi | sn | `--tripinfo-output` → `waitingTime` ortalaması | Düşük iyi |
| Ortalama / maks. kuyruk uzunluğu | araç (veya m) | `--queue-output` (canlıda `junction_metrics`) | Düşük iyi |
| Ortalama seyahat süresi | sn | `--tripinfo-output` → `duration` ortalaması | Düşük iyi |
| Trafik akışı (Throughput) | araç/saat | 1200 sn'de tamamlanan araç sayısı $\times 3$ | Yüksek iyi |
| Ortalama hız | m/s | `--tripinfo-output` → `routeLength / duration` ortalaması | Yüksek iyi |
| Ortalama duruş sayısı | adet/araç | `--tripinfo-output` → `waitingCount` ortalaması | Düşük iyi |

Yön-duyarlı yüzde iyileşme formülleri (pozitif değer = adaptif kontrol lehine iyileşme):

- **Düşük olması iyi metrikler** (bekleme süresi, kuyruk, seyahat süresi, duruş sayısı):
  $$\text{İyileşme (\%)} = \frac{\text{Sabit} - \text{Adaptif}}{\text{Sabit}} \times 100$$
- **Yüksek olması iyi metrikler** (throughput, ortalama hız):
  $$\text{İyileşme (\%)} = \frac{\text{Adaptif} - \text{Sabit}}{\text{Sabit}} \times 100$$

### 7.2. Senaryo Bazlı Karşılaştırma Tabloları (3 Seed: 42, 100, 2026)

Aşağıdaki tablolar, `experiments/results/summary.csv` dosyasındaki 18 deney koşumunun (`3 senaryo × 2 kontrol modu × 3 tohum`, `SYNC_MODE=true`, her koşum öncesi Spark/checkpoint sıfırlamalı) kesin sonuçlarından örneklem standart sapması ($n=3$) ile hesaplanmıştır. 18 koşumun tamamında **`0` teleport, `0` çarpışma** ve **`%99.17`** (`357 / 360` pencere) akış sürekliliği elde edilmiştir.

#### S1 — Normal Trafik (Baz Senaryo, Adaptif Karar Sayısı: `2, 0, 2`)
| Metrik | Sabit Zamanlı (Ort. ± Std) | Adaptif Kontrol (Ort. ± Std) | İyileşme (%) |
|---|---:|---:|---:|
| Ortalama bekleme süresi (sn) | `29.70 ± 0.99` | `29.72 ± 0.96` | `-0.07%` |
| Ortalama kuyruk (araç) | `1.63 ± 0.08` | `1.62 ± 0.07` | `+0.39%` |
| Maksimum kuyruk (araç) | `10.19 ± 1.25` | `11.76 ± 3.98` | `-15.46%` |
| Ortalama seyahat süresi (sn) | `128.68 ± 2.16` | `128.84 ± 2.17` | `-0.12%` |
| Throughput (araç/saat) | `577.0 ± 45.5` | `578.0 ± 45.8` | `+0.17%` |
| Ortalama hız (m/s) | `10.67 ± 0.16` | `10.67 ± 0.16` | `+0.01%` |
| Ortalama duruş sayısı | `1.22 ± 0.04` | `1.25 ± 0.08` | `-1.91%` |

#### S2 — Yüksek Yoğunluk (250–850 sn Ana Yön Talep Artışı, Adaptif Karar Sayısı: `9, 8, 11`)
| Metrik | Sabit Zamanlı (Ort. ± Std) | Adaptif Kontrol (Ort. ± Std) | İyileşme (%) |
|---|---:|---:|---:|
| Ortalama bekleme süresi (sn) | `56.17 ± 5.20` | **`34.64 ± 2.09`** | **`+38.33%`** |
| Ortalama kuyruk (araç) | `5.43 ± 0.33` | **`3.70 ± 0.28`** | **`+31.94%`** |
| Maksimum kuyruk (araç) | `29.35 ± 0.30` | **`27.50 ± 2.74`** | **`+6.31%`** |
| Ortalama seyahat süresi (sn) | `183.71 ± 9.76` | **`160.08 ± 6.79`** | **`+12.86%`** |
| Throughput (araç/saat) | `1144.0 ± 44.9` | **`1153.0 ± 51.7`** | **`+0.79%`** |
| Ortalama hız (m/s) | `8.77 ± 0.30` | **`9.75 ± 0.27`** | **`+11.16%`** |
| Ortalama duruş sayısı | `1.99 ± 0.17` | **`1.70 ± 0.15`** | **`+14.80%`** |

#### S3 — Bozulma Senaryosu (250–850 sn Yan Yol Yoğunluğu + 300–800 sn K2 Şerit Kapanması, Adaptif Karar Sayısı: `11, 16, 10`)
| Metrik | Sabit Zamanlı (Ort. ± Std) | Adaptif Kontrol (Ort. ± Std) | İyileşme (%) |
|---|---:|---:|---:|
| Ortalama bekleme süresi (sn) | `31.19 ± 2.35` | `31.93 ± 3.20` | `-2.36%` |
| Ortalama kuyruk (araç) | `4.35 ± 0.50` | **`4.15 ± 0.44`** | **`+4.59%`** |
| Maksimum kuyruk (araç) | `21.72 ± 1.14` | `23.53 ± 1.21` | `-8.35%` |
| Ortalama seyahat süresi (sn) | `124.96 ± 3.34` | `127.81 ± 5.38` | `-2.28%` |
| Throughput (araç/saat) | `1433.0 ± 57.7` | **`1448.0 ± 66.1`** | **`+1.05%`** |
| Ortalama hız (m/s) | `9.49 ± 0.32` | `9.29 ± 0.37` | `-2.10%` |
| Ortalama duruş sayısı | `1.25 ± 0.09` | `1.47 ± 0.10` | `-17.39%` |

### 7.3. Trafik Bulgularının Değerlendirilmesi
- **S1 — Baz Performansın Korunması:** Dengeli ve düşük trafik talebi altında ardışık 3 pencere ve hysteresis kuralları sayesinde sistem gereksiz plan değişiminden kaçınmış, 1200 sn boyunca tohum başına yalnızca `2, 0, 2` karar üretmiştir. Ortalama bekleme süresi (`-0.07%`), ortalama seyahat süresi (`-0.12%`), ortalama hız (`+0.01%`) ve ortalama kuyruk (`+0.39%`) neredeyse sabit zamanlı baz hat ile özdeş kalmıştır. `seed=2026` koşumundaki kısa süreli anlık bir yoğunluk pikinde plan geçişinin gecikmesi nedeniyle maksimum kuyruk `10.19 → 11.76` araç (`-15.46%`) olarak kaydedilmiş, ancak genel akış ve ortalama bekleme etkilenmemiştir.
- **S2 — Ana Koridor Zirvesinde Belirgin İyileşme:** 250–850 sn aralığındaki yoğun ana arter talebinde adaptif kontrol her üç tohumda (`9, 8, 11` karar) `PLAN_HIGH_MAIN` planını zamanında devreye alarak **7 trafik metriğinin tamamında** iyileşme sağlamıştır. Ortalama bekleme süresi **`%38.33`** (`56.17 → 34.64 sn`), ortalama kuyruk **`%31.94`** (`5.43 → 3.70 araç`, ana yön ortalaması `5.12 → 3.33 araç`), ortalama duruş sayısı **`%14.80`**, ortalama seyahat süresi **`%12.86`** azalmış; ortalama hız **`%11.16`** artmıştır. Ayrıca bekleme süresindeki standart sapmanın `5.20 sn`'den `2.09 sn`'ye inmesi, adaptif kontrolün farklı rastgele trafik profillerinde daha kararlı sonuç verdiğini göstermektedir.
- **S3 — Karmaşık Bozulma ve Çift Yönlü Yük Altında Ödünleşim:** Yan yollardan yoğun katılım (250–850 sn) ile K2 doğu yaklaşımındaki şerit kapanmasının (300–800 sn) çakıştığı bu senaryoda adaptif kontrol (`11, 16, 10` karar) toplam ortalama kuyruğu **`%4.59`** (`4.35 → 4.15 araç`), ana yön ortalama kuyruğunu `2.65 → 2.14 araç` azaltmış ve koridordan geçen araç akışını (throughput) **`%1.05`** (`1433 → 1448 araç/saat`) artırmıştır. Öte yandan, iki yönün aynı anda dar boğaza girdiği aralıklarda 3 ardışık pencere onay süresi, 40 sn cooldown ve sabit eşik geçişleri nedeniyle yan yol kuyruğu (`1.71 → 2.02 araç`), ortalama bekleme süresi (`-2.36%`) ve duruş sayısı (`-17.39%`) hafif artış göstermiştir. Bu bulgu, tek yönlü baskın zirvelerde (`S2`) son derece etkili olan kural tabanlı kontrolün, eşzamanlı iki yönlü doygunluk + fiziksel şerit daralması (`S3`) altında yönler arası doğal bir bekleme-kuyruk ödünleşimi (*trade-off*) sergilediğini ortaya koymaktadır.
