FROM python:3.10-slim


WORKDIR /app

# per conflunet kakpa
RUN apt-get update && \
    apt-get install -y gcc librdkafka-dev && \
    rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt


COPY app ./app


#  Esponiamo la porta 8001 per Prometheus
EXPOSE 8001

ENV PYTHONPATH=/app

CMD ["python", "-m", "app.main"]