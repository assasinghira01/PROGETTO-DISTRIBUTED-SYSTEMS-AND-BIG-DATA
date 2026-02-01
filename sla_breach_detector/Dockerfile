
FROM python:3.10-slim


WORKDIR /app


RUN apt-get update && \
    apt-get install -y gcc librdkafka-dev && \
    rm -rf /var/lib/apt/lists/*


COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt


COPY app ./app


#  Esponiamo la porta 8002 per le API Flask dello SLA Detector
EXPOSE 8002

ENV PYTHONPATH=/app

CMD ["python", "-m", "app.main"]