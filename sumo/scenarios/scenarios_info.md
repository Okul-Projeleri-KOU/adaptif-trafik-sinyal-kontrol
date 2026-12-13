# Trafik Senaryoları ve Sabit Zamanlı Doğrulama Özeti

Bu belge, Antalya / Alanya 25 Metrelik Yol (Şevket Tokuş Caddesi) koridoru için üretilen 3 trafik senaryosunu (S1, S2, S3), 3 rastgele tohum (seed) yapısını ve sabit zamanlı referans sinyal planıyla yapılan 9 koşumluk doğrulama sonuçlarını özetler.

## 1. Dosya Yapısı ve Adlandırma Standardı

Tüm senaryo dosyaları `sumo/scenarios/` altında düz ve standart bir adlandırma şemasıyla yer alır (`generate_scenarios.py` tarafından deterministik olarak üretilir):

- **Rota dosyaları (9 adet):** `{SENARYO}_seed{SEED}.rou.xml` (`S1`, `S2`, `S3` × `42`, `100`, `2026`)
- **SUMO yapılandırma dosyaları (9 adet):** `{SENARYO}_seed{SEED}.sumocfg`
- **S3 bozulma tanımı:** `S3_disruption.add.xml` (300–800 sn aralığında K2 doğu ana yaklaşımı `187029079#4` üzerinde sağ şerit `187029079#4_0` kapanması)
- **Simülasyon süresi:** Her senaryoda `0–1200 sn` (`step-length = 1.0 sn`)
- **Araç tipi dağılımı:** `%88` binek (`car`), `%8` hafif ticari (`van`), `%4` otobüs (`bus`)
- **Rastgele kalkış süreci:** Her rota ve zaman penceresi için sabit seed ile Poisson (üstel aralıklı) kalkış zamanları

## 2. Senaryo Profilleri ve Akış Oranları (araç/saat)

### S1 — Normal Trafik (Baz Senaryo, 0–1200 sn)
Ana arter ve yan yollarda dengeli, akıcı baz talep. Sabit zamanlı kontrolde tıkanma oluşmaz; kavşak kuyrukları tüm pencerelerde `LOW` / alt-`MEDIUM` bandında kalır (`high_enter = 12.0` eşiği aşılmaz).

| Rota | Yön / Yaklaşım | 0–1200 sn (araç/saat) |
|---|---|---:|
| `main_WE_full` | Ana arter Batı → Doğu (K1 → K2 → K3) | 150 |
| `main_EW_full` | Ana arter Doğu → Batı (K3 → K2 → K1) | 165 |
| `side_K1_to_south` / `side_K1_to_east` | K1 yan yol (Stad Cad.) | 65 / 35 |
| `side_K2_to_west` / `side_K2_to_east` | K2 yan yol (Yayla Yolu Cad.) | 60 / 45 |
| `side_K3_to_east` / `side_K3_to_west` | K3 yan yol (Hacet Cad.) | 55 / 30 |

### S2 — Yüksek Yoğunluk (Ana Yön Talep Artışı)
Baz akış üzerine **250–850 sn** aralığında ana koridorda (`main_WE_full` ve `main_EW_full`) belirgin zirve talep artışı uygulanır. Sabit zamanlı kontrolde ana yönde yüksek kuyruk ve bekleme artışı oluşarak `configs/thresholds.yaml` içindeki `high_enter` eşiği aşılır (`PLAN_HIGH_MAIN` tetiklenme koşulu).

| Rota | 0–250 sn | 250–850 sn (Zirve) | 850–1200 sn |
|---|---:|---:|---:|
| `main_WE_full` | 180 | **720** | 170 |
| `main_EW_full` | 200 | **780** | 185 |
| `side_K1_to_south` / `side_K1_to_east` | 70 / 40 | 90 / 50 | 70 / 40 |
| `side_K2_to_west` / `side_K2_to_east` | 65 / 45 | 80 / 55 | 65 / 45 |
| `side_K3_to_east` / `side_K3_to_west` | 55 / 35 | 65 / 40 | 55 / 35 |

### S3 — Bozulma Senaryosu (Yan Yoldan Yoğun Katılım + K2 Şerit Kapanması)
**250–850 sn** aralığında K1, K2 ve K3 yan yollarından yoğun katılım uygulanır; ayrıca **300–800 sn** aralığında `S3_disruption.add.xml` ile K2 doğu ana yaklaşımında (`187029079#4_0`) tek şerit kapanması (kapasite azalması) oluşturulur. Sabit zamanlı kontrolde özellikle yan yol kuyrukları S1'e kıyasla 3–4 kat artarak `high_enter` eşiğini aşar (`PLAN_HIGH_SIDE` ve adaptif kontrol farkı).

| Rota | 0–250 sn | 250–850 sn (Bozulma) | 850–1200 sn |
|---|---:|---:|---:|
| `main_WE_full` | 170 | 210 | 160 |
| `main_EW_full` | 190 | 270 | 180 |
| `side_K1_to_south` / `side_K1_to_east` | 80 / 45 | **460 / 240** | 70 / 40 |
| `side_K2_to_west` / `side_K2_to_east` | 75 / 55 | **420 / 280** | 65 / 45 |
| `side_K3_to_east` / `side_K3_to_west` | 65 / 40 | **260 / 160** | 55 / 35 |

## 3. Sabit Zamanlı Doğrulama Sonuçları (9 Koşum, Eclipse SUMO 1.29.0)

Tüm 9 koşum `0 hata`, `0 gridlock` ve `0 teleport` ile tamamlanmıştır. Maksimum kuyruk değerleri 10 sn pencere ortalamaları üzerinden yaklaşık araç sayısı (`queueing_length / 7.0 m`) olarak hesaplanmıştır.

| Senaryo | Seed | Tamamlanan Araç | Teleport | Ort. Bekleme (sn) | Ort. Seyahat (sn) | Maks. Main Kuyruk (K1 / K2 / K3) | Maks. Side Kuyruk (K1 / K2 / K3) | `>= 12` Pencere (Main / Side) |
|---|---:|---:|---:|---:|---:|---|---|---|
| S1 | 42 | 206 | 0 | 29.4 | 130.9 | 7.9 / 7.4 / 6.6 | 3.8 / 3.9 / 2.8 | 0 / 0 |
| S1 | 100 | 176 | 0 | 30.8 | 126.5 | 8.7 / 9.3 / 6.3 | 2.8 / 3.0 / 3.8 | 0 / 0 |
| S1 | 2026 | 195 | 0 | 28.9 | 128.6 | 10.1 / 8.6 / 6.5 | 5.7 / 2.6 / 1.8 | 0 / 0 |
| S2 | 42 | 398 | 0 | 61.5 | 192.3 | **21.4 / 16.5 / 29.3** | 3.8 / 2.8 / 2.8 | **70** / 0 |
| S2 | 100 | 369 | 0 | 55.9 | 185.7 | **21.4 / 17.5 / 29.7** | 4.6 / 2.8 / 1.8 | **68** / 0 |
| S2 | 2026 | 377 | 0 | 51.1 | 173.1 | **21.1 / 17.8 / 26.9** | 4.3 / 4.1 / 2.7 | **64** / 0 |
| S3 | 42 | 457 | 0 | 29.3 | 121.2 | 13.6 / 8.6 / 13.8 | **15.8 / 8.8 / 4.7** | 9 / **9** |
| S3 | 100 | 495 | 0 | 33.8 | 127.6 | 17.1 / 16.1 / 19.5 | **15.0 / 11.8 / 4.7** | 18 / **13** |
| S3 | 2026 | 481 | 0 | 30.5 | 126.1 | 16.8 / 9.8 / 15.8 | **14.7 / 11.3 / 4.7** | 12 / **5** |

## 4. Yeniden Üretim

```bash
.venv/bin/python3 sumo/scenarios/generate_scenarios.py
```
