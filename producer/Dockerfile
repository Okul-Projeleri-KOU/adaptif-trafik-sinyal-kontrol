# TraCI producer: headless SUMO + Python. Build context = repo koku:
#   docker build -f producer/Dockerfile .
# Kod /app altinda repo duzeniyle durur (producer/, sumo/, configs/);
# traci_producer.py PROJECT_ROOT'u dosya konumundan buldugu icin bu duzen sart.
FROM python:3.11-slim

# sumo ikilisi headless modda bile X11/GL kutuphanelerine dinamik baglanir
RUN apt-get update \
    && apt-get install -y --no-install-recommends libx11-6 libxext6 libxrender1 libgl1 libatomic1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY producer/requirements.txt /tmp/producer-requirements.txt
# traci/sumolib ile ayni surum: sumo ikili dosyasi pip paketinden gelir (apt kurulumu yok)
RUN pip install --no-cache-dir -r /tmp/producer-requirements.txt eclipse-sumo==1.29.0 sumo-data==1.29.0

ENV SUMO_HOME=/usr/local/lib/python3.11/site-packages/sumo \
    SUMO_BINARY=sumo \
    PYTHONUNBUFFERED=1

COPY producer ./producer
COPY configs ./configs
COPY sumo ./sumo

# Parametreler ortam degiskeniyle gelir: SCENARIO, SEED, CONTROL_MODE, SIM_DURATION_S,
# SIM_STEP_DELAY_MS, KAFKA_BOOTSTRAP, RUN_ID
CMD ["python", "producer/traci_producer.py"]
