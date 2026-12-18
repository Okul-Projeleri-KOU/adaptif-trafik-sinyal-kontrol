# Karar servisi: traffic.metrics.windowed -> traffic.control.commands. Build context = repo koku:
#   docker build -f decision_service/Dockerfile .
FROM python:3.11-slim

WORKDIR /app

COPY decision_service/requirements.txt /tmp/decision-requirements.txt
RUN pip install --no-cache-dir -r /tmp/decision-requirements.txt

ENV PYTHONUNBUFFERED=1

COPY decision_service ./decision_service
COPY configs ./configs

CMD ["python", "decision_service/service.py"]
