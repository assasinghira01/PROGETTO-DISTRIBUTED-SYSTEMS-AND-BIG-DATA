FROM python:3.10-slim


WORKDIR /app


# per conflunet kakfa
RUN apt-get update && \
    apt-get install -y gcc librdkafka-dev && \
    rm -rf /var/lib/apt/lists/*


COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt


COPY app ./app

# Esponiamo la porta 8003 per Prometheus
EXPOSE 8003

ENV PYTHONPATH=/app

CMD ["python", "-m", "app.main"]