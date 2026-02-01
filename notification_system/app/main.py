import json
import sys
import time
import os
import smtplib  #  Per invio reale
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic
from prometheus_client import start_http_server, Counter, Gauge # per le metriche

# --- CONFIGURAZIONE MONITORING ---
NODE_NAME = os.getenv('K8S_NODE_NAME', 'local-machine')
SERVICE_NAME = "notification-system"

# 1. COUNTER: Contiamo il numero di email per utente
EMAILS_PER_USER = Counter(
    'emails_sent_by_user_total', 
    'Numero di email inviate a uno specifico utente',
    ['service', 'node', 'user_email']
)

# 2. GAUGE: Durata invio mail legata all'aeroporto

EMAIL_DURATION = Gauge(
    'email_sending_duration_seconds', 
    'Tempo impiegato per il processo di invio di un email a un dato areoporto',
    ['service', 'node', 'airport']
)

#  CONFIGURAZIONE SMTP 
SMTP_SERVER = "smtp.gmail.com"
SMTP_PORT = 587
SENDER_EMAIL = os.getenv("EMAIL_USER")      
SENDER_PASSWORD = os.getenv("EMAIL_PASS")   

#  CONFIGURAZIONE KAFKA
KAFKA_BROKER = 'kafka:9092'
TOPIC_ALARM = 'to-notifier'
GROUP_ID = 'notification-group'

def ensure_topic_exists():
    
    
    #Controlla se il topic esiste. Se non c'è, lo crea automaticamente.
    
    print(f"[INIT]  Controllo esistenza topic '{TOPIC_ALARM}'...", file=sys.stdout)
    
    admin_client = AdminClient({'bootstrap.servers': KAFKA_BROKER})
    
    # Definiamo il nuovo topic 
    topic_list = [NewTopic(TOPIC_ALARM, num_partitions=1, replication_factor=1)]

    # Proviamo a crearlo
    fs = admin_client.create_topics(topic_list)

    # Aspettiamo il risultato per ogni topic
    for topic, f in fs.items():
        try:
            f.result()  # Se non da errore, è stato creato
            print(f"[INIT]  Topic '{topic}' creato con successo!", file=sys.stdout)
        except Exception as e:
            # Se esiste andiamo avanti
            pass

def send_email_simulation(alert_data):
 
    
    # Start Cronometro per la Gauge
    start_time = time.time()

    user_email = alert_data.get('email', 'Sconosciuto')
    airport = alert_data.get('airport', '???')
    message_body = alert_data.get('message', 'Nessun messaggio')
    count = alert_data.get('current_flights', 0)
    threshold = alert_data.get('threshold', 0)
    
    # --- 1. STAMPA SIMULAZIONE (VISUALE) ---
    print("\n" + "█" * 60, file=sys.stdout)
    print(f"[EMAIL SENT SUCCESSFULLY]", file=sys.stdout)
    print(f"   To:      {user_email}", file=sys.stdout)
    print(f"   From:    noreply@opensky-alert.com", file=sys.stdout)
    print(f"   Subject:  ALERT TRAFFICO AEREO: {airport}", file=sys.stdout)
    print("-" * 60, file=sys.stdout)
    print(f"   {message_body}", file=sys.stdout)
    print(f"   (Dati tecnici: Rilevati {count} | Soglia impostata {threshold})", file=sys.stdout)
    print("█" * 60 + "\n", file=sys.stdout)
    sys.stdout.flush()

    # --- 2. INVIO FISICO (SMTP REALE) ---
    if SENDER_EMAIL and SENDER_PASSWORD:
        try:
            msg = MIMEMultipart()
            msg['From'] = SENDER_EMAIL
            msg['To'] = user_email
            msg['Subject'] = f"ALERT VOLI: {airport}"
            
            body = f"{message_body}\n\nDati rilevati: {count} voli (Soglia: {threshold}).\nSaluti dal Bot."
            msg.attach(MIMEText(body, 'plain'))

            server = smtplib.SMTP(SMTP_SERVER, SMTP_PORT)
            server.starttls()
            server.login(SENDER_EMAIL, SENDER_PASSWORD)
            server.sendmail(SENDER_EMAIL, user_email, msg.as_string())
            server.quit()
            print(f"[SMTP] Email inviata a {user_email}", file=sys.stdout)
        except Exception as e:
            print(f"[SMTP] Errore invio : {e}", file=sys.stdout)
    else:
        print("[SMTP] Credenziali mancanti, salto invio .", file=sys.stdout)

    # --- 3. AGGIORNAMENTO METRICHE PROMETHEUS ---

    # Calcolo durata totale
    duration = time.time() - start_time
    
    # Aggiorno il Counter (mail per utente)
    EMAILS_PER_USER.labels(service=SERVICE_NAME, node=NODE_NAME, user_email=user_email).inc()
    
    # Aggiorno la Gauge ( per aeroporto)
    EMAIL_DURATION.labels(service=SERVICE_NAME, node=NODE_NAME, airport=airport).set(duration)


def start_notifier():

    # AVVIO SERVER PROMETHEUS 
    start_http_server(8003)
    print("[METRICS] Server Prometheus attivo su porta 8003", file=sys.stdout)

    # PASSO 1: Assicuriamoci che il topic esista PRIMA di ascoltare
    ensure_topic_exists()

    print("[NOTIFIER] Avvio sistema di notifica...", file=sys.stdout)

    conf = {
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': GROUP_ID,
        'auto.offset.reset': 'latest'
    }

    consumer = Consumer(conf)
    consumer.subscribe([TOPIC_ALARM])

    print(f"[NOTIFIER] In attesa di messaggi su '{TOPIC_ALARM}'...", file=sys.stdout)
    sys.stdout.flush()

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error():
                print(f"[NOTIFIER]  Errore Kafka: {msg.error()}", file=sys.stdout)
                continue

            try:
                value = json.loads(msg.value().decode('utf-8'))
                send_email_simulation(value)
            except Exception as e:
                print(f"[NOTIFIER]  Errore parsing messaggio: {e}", file=sys.stdout)

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

if __name__ == "__main__":
    time.sleep(10) # Aspetta kafka
    start_notifier()