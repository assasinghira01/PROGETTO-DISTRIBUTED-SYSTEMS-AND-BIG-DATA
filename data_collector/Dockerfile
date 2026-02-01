FROM python:3.10-slim

WORKDIR /service

# per conflunet kakpa
RUN apt-get update && \
    apt-get install -y gcc librdkafka-dev && \
    rm -rf /var/lib/apt/lists/*



COPY data_collector/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY data_collector/app ./app


COPY protos/usermanager.proto .

RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. usermanager.proto

# Esponiamo la porta per Prometheus
EXPOSE 8000

ENV PYTHONPATH=/service

CMD ["python", "-m", "app.main"]