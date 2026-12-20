# Deney Kosucusu ve SUMO XML Ayristirici (Faz 5.1)

Bu klasor, `3 senaryo (S1, S2, S3) x 2 kontrol modu (fixed, adaptive) x 3 seed (42, 100, 2026) = 18`
deney kosumunu otomatik yurutmek, SUMO XML ciktilarini ayristirmak ve sonuclari hem
`experiments/results/summary.csv` dosyasina hem ClickHouse `traffic.experiment_summary` tablosuna
yazmak icin kullanilir.

## Dosyalar

- `sumo_xml_parser.py` — `.tripinfo.xml`, `.queue.xml` ve `.summary.xml` dosyalarini `sumo/network/lane_map.json` eslemesiyle ayristirir.
- `run_experiments.py` — 18 kosumu sirayla yurutur. Her kosum oncesi v3.0 kurali geregi `spark` konteynerini yeni `TARGET_RUN_ID` ile `--force-recreate` (`--reset-checkpoint`) olarak sifirdan baslatir, `healthy` olmasini bekler, `producer` servisini `SYNC_MODE=true` ve `SAVE_SUMO_OUTPUTS=true` ile calistirir.
- `test_xml_parser.py` — Ayristirici ve CSV yardimcilarinin birim testleri.

Ek Python paketi gerektirmez (yalnizca standart kutuphane + Docker Compose).

## Kullanim

### 1. Birim Testleri ve Dry-Run
```bash
python -m unittest experiments/test_xml_parser.py -v
python experiments/run_experiments.py --dry-run
```

### 2. Tek Kosumluk Hizli Dogrulama (S2, adaptive, seed 42)
```bash
python experiments/run_experiments.py --build --scenarios S2 --modes adaptive --seeds 42
```

### 3. Tum 18 Deney Kosumu
```bash
python experiments/run_experiments.py --build --skip-existing
```
- `--skip-existing`: Yari kesilme durumunda `experiments/results/summary.csv` icinde zaten tamamlanmis kosumlari atlayip kaldigi yerden devam eder.
- `--step-delay-ms 50` (varsayilan): Deney hizi; canli izleme icin `100` verilebilir.

### 4. Mevcut XML Ciktilarini Yeniden Ayristirma
```bash
python experiments/run_experiments.py --parse-only
```
