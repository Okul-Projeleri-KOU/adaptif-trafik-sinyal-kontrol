# Sinyal Planları Referans Tablosu (K1 – K2 – K3)

Bu belge, Antalya / Alanya 25 Metrelik Yol (Şevket Tokuş Caddesi) koridorundaki `K1`, `K2` ve `K3` kavşakları için [tls_plans.add.xml](tls_plans.add.xml) içinde tanımlanan sinyal planlarını ve doğrulama sonuçlarını özetler.

## 1. Faz Sırası ve Güvenlik Kuralı

Üç kavşağın tamamında `corridor.net.xml` ile birebir aynı **4 fazlı** yapı, aynı faz sırası, aynı state dizgeleri ve korunan **6 sn sarı güvenlik süreleri** kullanılır (tüm-kırmızı fazı orijinal ağda bulunmadığından 0 sn'dir):

- **Faz 0:** Ana arter (`main`) yeşil
- **Faz 1:** Ana arter (`main`) sarı (`6 sn` — sabit)
- **Faz 2:** Yan yol (`side`) yeşil
- **Faz 3:** Yan yol (`side`) sarı (`6 sn` — sabit)

> **Sabit Zamanlı Baz Hat Koruması:** SUMO, ek dosyadaki aynı kavşağa ait son `<tlLogic>` tanımını `t=0` anında aktif program olarak yükler. Bu nedenle her kavşakta orijinal `corridor.net.xml` süreleriyle birebir aynı olan `PLAN_FIXED` en sona yerleştirilmiştir; sabit zamanlı koşumlarda Faz 2.1 referans sonuçları değişmeden korunur.

## 2. Plan Süreleri Tablosu (K1, K2 ve K3 için)

| Plan Kimliği (`programID`) | Faz 0 (`main` Yeşil) | Faz 1 (`main` Sarı) | Faz 2 (`side` Yeşil) | Faz 3 (`side` Sarı) | Tüm-Kırmızı | Toplam Çevrim | Kullanım Amacı |
|---|---:|---:|---:|---:|---:|---:|---|
| **`PLAN_LOW`** | 24 sn | 6 sn | 18 sn | 6 sn | 0 sn | **54 sn** | Düşük yoğunlukta kısa çevrimle düşük bekleme |
| **`PLAN_MEDIUM`** | 36 sn | 6 sn | 24 sn | 6 sn | 0 sn | **72 sn** | Orta yoğunlukta ana artere hafif öncelikli dengeli akış |
| **`PLAN_HIGH_MAIN`** | 60 sn | 6 sn | 16 sn | 6 sn | 0 sn | **88 sn** | Ana arter yoğunluğunda (S2) ana yön kapasitesini artırma |
| **`PLAN_HIGH_SIDE`** | 20 sn | 6 sn | 54 sn | 6 sn | 0 sn | **86 sn** | Yan yol yoğunluğunda (S3) yan yol kuyruğunu tahliye etme |
| **`PLAN_FIXED`** *(t=0 varsayılan)* | 39 sn | 6 sn | 39 sn | 6 sn | 0 sn | **90 sn** | Sabit zamanlı referans plan (`corridor.net.xml` ile birebir) |

### Kavşak Bazlı State Dizgeleri (Tüm Planlarda Sabit)

| Kavşak | Faz 0 (`main` G) | Faz 1 (`main` y) | Faz 2 (`side` G) | Faz 3 (`side` y) |
|---|---|---|---|---|
| **K1** | `GGGggGGGggrrrr` | `yyyyyyyyyyrrrr` | `rrrrrrrrrrGGGG` | `rrrrrrrrrryyyy` |
| **K2** | `rrrrGGggGG` | `rrrryyyyyy` | `GGGGrrrrrr` | `yyyyrrrrrr` |
| **K3** | `GGGrrrGgg` | `yyyrrryyy` | `rrrGGGrrr` | `rrryyyrrr` |

## 3. Yön Etkinliği Doğrulama Özeti (250–850 sn Aralığı, Seed 42)

| Senaryo | Uygulanan Plan | Ort. `main` Kuyruk (araç) | Ort. `side` Kuyruk (araç) | Çarpışma | Teleport | Hedef Yönde İyileşme |
|---|---|---:|---:|---:|---:|---:|
| S2 | `PLAN_FIXED` | 17.12 | 1.68 | 0 | 0 | — |
| S2 | `PLAN_HIGH_MAIN` | **5.14** | 3.41 | 0 | 0 | **%70.0** (`main`) |
| S3 | `PLAN_FIXED` | 7.87 | 7.16 | 0 | 0 | — |
| S3 | `PLAN_HIGH_SIDE` | 19.58 | **2.74** | 0 | 0 | **%61.7** (`side`) |

## 4. Test Komutu

```bash
.venv/bin/python sumo/network/test_signal_plans.py -v
```
