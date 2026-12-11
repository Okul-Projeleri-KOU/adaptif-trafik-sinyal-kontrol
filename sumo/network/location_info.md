# Yol Ağı Konum ve Dönüşüm Bilgileri

Bu belge, OpenStreetMap (OSM) verisinden SUMO yol ağına dönüştürülen Antalya / Alanya kentsel koridorunun konum, kavşak, şerit ve araç sürüm bilgilerini içerir.

## 1. Seçilen Konum ve Harita Kaynağı

- **Bölge:** Antalya / Alanya Merkez
- **Ana Arter:** 25 Metrelik Yol — Şevket Tokuş Caddesi (batıda Yunus Emre Caddesi, doğuda Hasan Akçalıoğlu Caddesi devamı)
- **Harita Kaynağı:** OpenStreetMap API v0.6 (`https://api.openstreetmap.org/api/0.6/map`)
- **Ham OSM İndirme Sınırları (Bounding Box):**
  - Batı (min_lon): `31.9880`
  - Güney (min_lat): `36.5410`
  - Doğu (max_lon): `32.0120`
  - Kuzey (max_lat): `36.5520`
- **SUMO Koridor Kırpma Sınırları (`--keep-edges.in-geo-boundary`):**
  - `31.9920, 36.5458, 32.0085, 36.5502`
- **Projeksiyon:** UTM Zone 36N (WGS84, metre)

## 2. Sinyalize Kavşaklar (K1 – K2 – K3)

Ana arter üzerinde birbirine doğrudan bağlı, ardışık 3 adet sinyalize kavşak seçilmiş ve SUMO ağında hem kavşak (`junction`) hem de trafik ışığı (`tlLogic`) kimlikleri `K1`, `K2`, `K3` olarak standartlaştırılmıştır.

| Kimlik | Kavşak Adı | Enlem (lat) | Boylam (lon) | SUMO XY (m) | Giriş Şeritleri | Faz Yapısı | Orijinal OSM Cluster ID |
|---|---|---:|---:|---:|---|---|---|
| **K1** | Şevket Tokuş Cad. / Yunus Emre Cad. × Stad Cad. | `36.547276` | `31.994866` | `(331.52, 272.24)` | 4 `main` + 1 `side` (5) | 4 faz (39s/6s/39s/6s) | `cluster_10096032782_3823187126_3823187127_856418394_#1more` |
| **K2** | Şevket Tokuş Cad. × Yayla Yolu Cad. | `36.547183` | `32.002927` | `(1054.29, 254.51)` | 3 `main` + 2 `side` (5) | 4 faz (39s/6s/39s/6s) | `cluster_4014721043_4014721044_4014721045_432468150_#1more` |
| **K3** | Şevket Tokuş Cad. / Hasan Akçalıoğlu Cad. × Hacet Cad. | `36.547361` | `32.005956` | `(1319.26, 265.67)` | 2 `main` + 1 `side` (3) | 4 faz (39s/6s/39s/6s) | `cluster_13889503162_13889503167_1977832348_1977832360_#3more` |

### Kavşaklar Arası Bağlantı ve Ağ Özeti
- **K1 ↔ K2:** Çift yönlü kesintisiz bağlantı (~723 m kuş uçuşu mesafe).
- **K2 ↔ K3:** Çift yönlü kesintisiz bağlantı (~265 m kuş uçuşu mesafe).
- **Toplam Ağ Büyüklüğü:** `471` kenar (edge), `199` düğüm (junction), `3` trafik ışığı (`K1`, `K2`, `K3`), `13` izlenen giriş şeridi (`9` main, `4` side).
- Her 3 kavşakta da standart 4 fazlı (90 sn çevrimli) sinyal yapısı bulunduğu için Faz 3'te eklenecek çoklu adaptif sinyal planları (`PLAN_LOW`, `PLAN_MEDIUM`, `PLAN_HIGH_MAIN`, `PLAN_HIGH_SIDE`) ile tam uyumludur.

## 3. Kullanılan Araçlar ve Dönüşüm Parametreleri

- **SUMO Sürümü:** Eclipse SUMO `1.29.0` (`eclipse-sumo`, `sumolib`, `traci`)
- **Temel `netconvert` Komutu:**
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
- **Standartlaştırma:** Üretilen ağ plain-XML formatına çıkarılıp 3 sinyalize kavşağın hem `junction` hem `tlLogic` kimlikleri `K1`, `K2`, `K3` olarak yeniden adlandırılmış ve `netconvert` ile yeniden derlenerek [corridor.net.xml](corridor.net.xml) üretilmiştir.
- **Not:** `.gitignore` kuralı (`*.osm`) gereği ham `map.osm` dosyası yalnızca yerel ortamda tutulur, Git deposuna eklenmez.
