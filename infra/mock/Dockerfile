FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY mock_producer.py .
ENTRYPOINT ["python", "-u", "mock_producer.py"]
