import json
import sys
import time
import os
import psycopg2
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic  
from prometheus_client import start_http_server, Counter, Gauge


# --- CONFIGURAZIONE MONITORING ---
NODE_NAME = os.getenv('K8S_NODE_NAME', 'local-machine')
SERVICE_NAME = "alert-system"

# 1.  METRICHE COUNTER: 
MESSAGES_PROCESSED = Counter(
    'alert_messages_processed_total', 
    'Totale messaggi Kafka analizzati',
    ['service', 'node']
)

ALERTS_SENT = Counter(
    'alerts_sent_total', 
    'Totale allarmi inviati al notificatore',
    ['service', 'node', 'type']
)

 # 1. METRICHE GAUGE: 
PROCESSING_TIME = Gauge(
    'alert_processing_duration_seconds', 
    'Tempo impiegato per analizzare le soglie per areoporto e inviare ',
    ['service', 'node', 'airport']
)

# --- CONFIGURAZIONE ---
KAFKA_BROKER = 'kafka:9092'
TOPIC_INPUT = 'to-alert-system'
TOPIC_OUTPUT = 'to-notifier'
GROUP_ID = 'alert-system-group'

# --- CONFIGURAZIONE DB ---
DB_HOST = "data-db"
DB_NAME = "data_db"
DB_USER = "postgres"
DB_PASS = "password"

def get_db_connection():
    try:
        conn = psycopg2.connect(
            host=DB_HOST, database=DB_NAME, user=DB_USER, password=DB_PASS
        )
        return conn
    except Exception as e:
        print(f"[ALERT DB]  Errore connessione DB: {e}", file=sys.stdout)
        return None

# --- FUNZIONE PER CREARE IL TOPIC 
def ensure_topic_exists(topic_name):
    """Crea il topic se non esiste"""
    print(f"[INIT]  Controllo esistenza topic '{topic_name}'...", file=sys.stdout)
    admin_client = AdminClient({'bootstrap.servers': KAFKA_BROKER})
    topic_list = [NewTopic(topic_name, num_partitions=1, replication_factor=1)]
    fs = admin_client.create_topics(topic_list)
    for topic, f in fs.items():
        try:
            f.result()
            print(f"[INIT] Topic '{topic}' creato!", file=sys.stdout)
        except Exception as e:
            # Se esiste andiamo avanti
            pass

def start_alert_system():
    # 1. CREIAMO IL TOPIC PRIMA DI ASCOLTARE

    # Avvia il server delle metriche Prometheus sulla porta 8001 
    # (Usiamo 8001 perché la 8000 è del data-collector)
    start_http_server(8001)
    print(f"[METRICS] Server Prometheus pronto sulla porta 8001", file=sys.stdout)
    ensure_topic_exists(TOPIC_INPUT)

    print("[ALERT] Avvio Alert System Completo (High & Low)...", file=sys.stdout)

    consumer = Consumer({
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': GROUP_ID,
        'auto.offset.reset': 'latest'
    })
    
    # Ora possiamo sottoscriverci senza errori
    consumer.subscribe([TOPIC_INPUT])
    
    producer = Producer({'bootstrap.servers': KAFKA_BROKER})

    print(f"[ALERT]  In ascolto su '{TOPIC_INPUT}'", file=sys.stdout)
    sys.stdout.flush()

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error():
                print(f"[ALERT]  Errore Kafka: {msg.error()}", file=sys.stdout)
                continue

            # Inizio misurazione tempo e incremento counter messaggi
            start_time = time.time()
            MESSAGES_PROCESSED.labels(service=SERVICE_NAME, node=NODE_NAME).inc()

            try:
                # 1. Dati da Kafka
                data = json.loads(msg.value().decode('utf-8'))
                airport = data.get('airport')
                current_flights = data.get('total')
                
                print(f"[ALERT]  Analisi {airport}: {current_flights} voli.", file=sys.stdout)

                # 2. Interroghiamo il DB
                conn = get_db_connection()
                if not conn: continue

                cur = conn.cursor()
                query = """
                    SELECT user_email, high_value, low_value 
                    FROM interests 
                    WHERE airport_code = %s
                """
                cur.execute(query, (airport,))
                interested_users = cur.fetchall()
                cur.close()
                conn.close()

                # 3. Logica di Controllo
                alerts_sent = 0
                for user in interested_users:
                    email = user[0]
                    high_val = user[1]
                    low_val = user[2]
                    
                    alert_type = None
                    threshold_triggered = 0
                    msg_text = ""

                    if high_val is not None and current_flights > high_val:
                        alert_type = "TRAFFICO ECCESSIVO"
                        threshold_triggered = high_val
                        msg_text = f"Attenzione {email}! A {airport} troppi voli ({current_flights} > {high_val})."

                    elif low_val is not None and current_flights < low_val:
                        alert_type = "TRAFICCO BASSO"
                        threshold_triggered = low_val
                        msg_text = f"Attenzione {email}! A {airport} pochi voli ({current_flights} < {low_val})."

                    if alert_type:
                        print(f"[ALERT]  {alert_type} per {email}", file=sys.stdout)
                        
                        payload = {
                            "type": "USER_ALERT",
                            "email": email,
                            "airport": airport,
                            "message": msg_text,
                            "current_flights": current_flights,
                            "threshold": threshold_triggered
                        }
                        producer.produce(TOPIC_OUTPUT, value=json.dumps(payload).encode('utf-8'))
                        # Metrica Counter: incrementa per tipo di allarme
                        ALERTS_SENT.labels(service=SERVICE_NAME, node=NODE_NAME, type=alert_type).inc()
                        alerts_sent += 1
                
                if alerts_sent > 0:
                    producer.flush()
                    print(f"[ALERT] Inviati {alerts_sent} allarmi.", file=sys.stdout)

                # Registra Gauge: tempo di elaborazione per questo messaggio
                
                duration = time.time() - start_time
                PROCESSING_TIME.labels(service=SERVICE_NAME, node=NODE_NAME, airport=airport).set(duration)

                sys.stdout.flush()

            except Exception as e:
                print(f"[ALERT] Errore: {e}", file=sys.stdout)

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

if __name__ == "__main__":
   
    start_alert_system()