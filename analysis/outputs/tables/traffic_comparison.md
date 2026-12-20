# Deneysel Karşılaştırma ve Sistem Performansı Tabloları (18 Koşum)

Yön-duyarlı `% iyileşme`: düşük olması iyi metriklerde `((Sabit − Adaptif) / Sabit) × 100`, yüksek olması iyi metriklerde (Throughput, Ort. Hız) `((Adaptif − Sabit) / Sabit) × 100`. Pozitif değer adaptif kontrol lehine iyileşmeyi gösterir (`n = 3` seed: `42, 100, 2026`; örneklem std `ddof=1`).

## 1. Senaryo Bazlı Trafik Performansı (Ort. ± Std ve % İyileşme)

### S1 — Normal Trafik

| Metrik | Birim | Sabit Zamanlı (Ort. ± Std) | Adaptif (Ort. ± Std) | İyileşme (%) |
|---|---|---:|---:|---:|
| Ort. Bekleme Süresi | sn | 29.70 ± 0.99 | 29.72 ± 0.96 | -0.07% |
| Ort. Kuyruk Uzunluğu | araç | 1.63 ± 0.08 | 1.62 ± 0.07 | +0.39% |
| Maks. Kuyruk Uzunluğu | araç | 10.19 ± 1.25 | 11.76 ± 3.98 | -15.46% |
| Ort. Seyahat Süresi | sn | 128.68 ± 2.16 | 128.84 ± 2.17 | -0.12% |
| Throughput | araç/sa | 577.0 ± 45.5 | 578.0 ± 45.8 | +0.17% |
| Ort. Hız | m/sn | 10.67 ± 0.16 | 10.67 ± 0.16 | +0.01% |
| Ort. Duruş Sayısı | duruş | 1.22 ± 0.04 | 1.25 ± 0.08 | -1.91% |

### S2 — Ana Yön Yoğunluğu

| Metrik | Birim | Sabit Zamanlı (Ort. ± Std) | Adaptif (Ort. ± Std) | İyileşme (%) |
|---|---|---:|---:|---:|
| Ort. Bekleme Süresi | sn | 56.17 ± 5.20 | 34.64 ± 2.09 | **+38.33%** |
| Ort. Kuyruk Uzunluğu | araç | 5.43 ± 0.33 | 3.70 ± 0.28 | **+31.94%** |
| Maks. Kuyruk Uzunluğu | araç | 29.35 ± 0.30 | 27.50 ± 2.74 | **+6.31%** |
| Ort. Seyahat Süresi | sn | 183.71 ± 9.76 | 160.08 ± 6.79 | **+12.86%** |
| Throughput | araç/sa | 1144.0 ± 44.9 | 1153.0 ± 51.7 | +0.79% |
| Ort. Hız | m/sn | 8.77 ± 0.30 | 9.75 ± 0.27 | **+11.16%** |
| Ort. Duruş Sayısı | duruş | 1.99 ± 0.17 | 1.70 ± 0.15 | **+14.80%** |

### S3 — Yan Yol + Şerit Kapanması

| Metrik | Birim | Sabit Zamanlı (Ort. ± Std) | Adaptif (Ort. ± Std) | İyileşme (%) |
|---|---|---:|---:|---:|
| Ort. Bekleme Süresi | sn | 31.19 ± 2.35 | 31.93 ± 3.20 | -2.36% |
| Ort. Kuyruk Uzunluğu | araç | 4.35 ± 0.50 | 4.15 ± 0.44 | +4.59% |
| Maks. Kuyruk Uzunluğu | araç | 21.72 ± 1.14 | 23.53 ± 1.21 | -8.35% |
| Ort. Seyahat Süresi | sn | 124.96 ± 3.34 | 127.81 ± 5.38 | -2.28% |
| Throughput | araç/sa | 1433.0 ± 57.7 | 1448.0 ± 66.1 | +1.05% |
| Ort. Hız | m/sn | 9.49 ± 0.32 | 9.29 ± 0.37 | -2.10% |
| Ort. Duruş Sayısı | duruş | 1.25 ± 0.09 | 1.47 ± 0.10 | -17.39% |

## 2. Sistem Performansı ve Gecikme Kırılımı

| Metrik | Değer | Açıklama |
|---|---:|---|
| Toplam Deney Koşumu | 18 | 3 senaryo × 2 mod × 3 seed (0 teleport, 0 çarpışma) |
| Akış Sürekliliği (Ort. / Min.) | %99.17 / %99.17 | Hedef ≥ %99 (her koşumda 357/360 pencere) |
| İşlenen Kayıt Hızı (Sabit / Adaptif) | 231.9 / 51.5 kayıt/sn | Adaptif modda `SYNC_MODE=true` pencere beklemesi dahildir |
| Toplam Adaptif Plan Değişikliği | 69 karar | 9 adaptif koşum toplamı |
| Uçtan Uca Gecikme (Ort. / p50 / p95 / Maks.) | 4163.0 / 4218.0 / 4786.0 / 5271 ms | `applied_ts_ms − max_event_ts_ms` |
| ↳ Spark + Pencere Kapanma (Watermark 5 sn) | 4037.0 ms | `spark_ts_ms − max_event_ts_ms` |
| ↳ Karar Servisi | 40.1 ms | `decision_ts_ms − spark_ts_ms` |
| ↳ TraCI Uygulama | 85.9 ms | `applied_ts_ms − decision_ts_ms` |
| ↳ Pencere Sonrası Aktif Kontrol (Karar + TraCI) | **126.0 ms** | Watermark hariç gerçek zamanlı tepki süresi |

### Pencere Kapanma Gecikmesi (Tüm Pencereler — Watermark Dahil)

| Kontrol Modu | Pencere Sayısı | Ort. (ms) | p50 (ms) | p95 (ms) | Maks. (ms) |
|---|---:|---:|---:|---:|---:|
| adaptive | 3213 | 4055.8 | 4071 | 4444 | 4944 |
| fixed | 3213 | 2059.3 | 2066 | 2512 | 3014 |

## 3. Tüm 18 Koşumun Ham Özet Tablosu

| Run ID | Bekleme (sn) | Ort. Kuyruk | Maks. Kuyruk | Seyahat (sn) | Throughput (araç/sa) | Hız (m/sn) | Duruş | Tamamlanan | Karar | Süreklilik (%) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `S1_adaptive_seed42` | 29.35 | 1.70 | 9.57 | 130.85 | 618.0 | 10.80 | 1.22 | 206 | 2 | 99.17 |
| `S1_adaptive_seed100` | 30.81 | 1.56 | 9.36 | 126.55 | 528.0 | 10.49 | 1.18 | 176 | 0 | 99.17 |
| `S1_adaptive_seed2026` | 28.99 | 1.61 | 16.35 | 129.12 | 588.0 | 10.72 | 1.33 | 196 | 2 | 99.17 |
| `S1_fixed_seed42` | 29.37 | 1.72 | 9.57 | 130.86 | 618.0 | 10.80 | 1.22 | 206 | 0 | 99.17 |
| `S1_fixed_seed100` | 30.81 | 1.56 | 9.36 | 126.55 | 528.0 | 10.49 | 1.18 | 176 | 0 | 99.17 |
| `S1_fixed_seed2026` | 28.91 | 1.60 | 11.63 | 128.63 | 585.0 | 10.72 | 1.26 | 195 | 0 | 99.17 |
| `S2_adaptive_seed42` | 35.50 | 3.99 | 29.35 | 163.00 | 1209.0 | 9.65 | 1.80 | 403 | 9 | 99.17 |
| `S2_adaptive_seed100` | 36.16 | 3.67 | 28.80 | 164.93 | 1107.0 | 9.54 | 1.77 | 369 | 8 | 99.17 |
| `S2_adaptive_seed2026` | 32.26 | 3.44 | 24.35 | 152.32 | 1143.0 | 10.05 | 1.52 | 381 | 11 | 99.17 |
| `S2_fixed_seed42` | 61.52 | 5.80 | 29.32 | 192.33 | 1194.0 | 8.50 | 2.18 | 398 | 0 | 99.17 |
| `S2_fixed_seed100` | 55.85 | 5.32 | 29.67 | 185.69 | 1107.0 | 8.72 | 1.94 | 369 | 0 | 99.17 |
| `S2_fixed_seed2026` | 51.12 | 5.18 | 29.07 | 173.11 | 1131.0 | 9.09 | 1.85 | 377 | 0 | 99.17 |
| `S3_adaptive_seed42` | 28.29 | 3.66 | 22.40 | 121.63 | 1380.0 | 9.72 | 1.35 | 460 | 11 | 99.17 |
| `S3_adaptive_seed100` | 34.27 | 4.32 | 23.39 | 130.33 | 1512.0 | 9.08 | 1.53 | 504 | 16 | 99.17 |
| `S3_adaptive_seed2026` | 33.23 | 4.49 | 24.81 | 131.46 | 1452.0 | 9.07 | 1.53 | 484 | 10 | 99.17 |
| `S3_fixed_seed42` | 29.25 | 3.86 | 20.61 | 121.19 | 1371.0 | 9.79 | 1.16 | 457 | 0 | 99.17 |
| `S3_fixed_seed100` | 33.81 | 4.86 | 22.88 | 127.59 | 1485.0 | 9.15 | 1.34 | 495 | 0 | 99.17 |
| `S3_fixed_seed2026` | 30.51 | 4.34 | 21.67 | 126.09 | 1443.0 | 9.53 | 1.26 | 481 | 0 | 99.17 |
