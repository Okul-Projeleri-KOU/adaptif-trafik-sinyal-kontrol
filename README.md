# Adaptif Trafik Sinyal Kontrol Sistemi

SUMO + Kafka + Spark Structured Streaming + ClickHouse + Grafana ile gercek zamanli,
esik tabanli trafik sinyal kontrolu. (Yazilim Gelistirme I, 2. proje)

> Taslak README, proje ilerledikce doldurulacak.

## Gereksinimler
- Docker Desktop (Compose v2)
- ~6 GB bos RAM

## Calistirma
```
cp .env.example .env
docker compose up -d --build
```

Kafka topic'leri `kafka-init` ile otomatik olusur. Grafana: http://localhost:3000

## Klasorler
| Klasor | Icerik |
|---|---|
| `sumo/` | harita, senaryolar, sinyal planlari |
| `producer/` | TraCI + Kafka producer |
| `decision_service/` | esik karar servisi |
| `spark_streaming/` | pencere analizi |
| `clickhouse/` | tablo semalari |
| `grafana/` | dashboard |
| `experiments/`, `analysis/` | deney kosumu ve analiz |
| `configs/` | topic, sema, esik dosyalari |
