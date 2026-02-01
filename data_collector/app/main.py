import threading
import sys
import json  
import time
from kafka import KafkaConsumer
from prometheus_client import start_http_server

from app.database import init_db, get_db_connection
from app.scraper import fetch_opensky_data
from app.routes import app
worker_thread = None

print("Inizializzazione Database...", file=sys.stdout)
init_db() 


def listen_user_events():
    print("[KAFKA] Inizializzazione Consumer...", flush=True)
    consumer = None
    
    while consumer is None:
        try:
            consumer = KafkaConsumer(
                'user-events', 
                bootstrap_servers=['kafka:9092'],
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                request_timeout_ms=5000 
            )
            print("[KAFKA] Connesso e in ascolto!", flush=True)
        except Exception as e:
            print(f"[KAFKA] Broker non pronto ({e}). Riprovo tra 5s...", flush=True)
            time.sleep(5)

    for msg in consumer:
        try:
            event = msg.value
            if event.get('action') == 'DELETE_USER':
                email = event.get('email')
                print(f"[CLEANUP] Rimozione interessi per {email}...", flush=True)
                
                conn = get_db_connection()
                if conn:
                    cur = conn.cursor()
                    cur.execute("DELETE FROM interests WHERE user_email = %s", (email,))
                    conn.commit()
                    cur.close()
                    conn.close()
                    print(f"[CLEANUP] OK: {email} rimosso.")
        except Exception as e:
            print(f"[ERROR KAFKA LOOP] {e}")


# -------------------------------------------------
# VARIABILE GLOBALE: garantisce UN SOLO WORKER
# -------------------------------------------------



def start_automatic_worker():
  
    global worker_thread

    if worker_thread and worker_thread.is_alive():
        return

    print("[SYSTEM] Avvio Worker Automatico", file=sys.stdout)
    sys.stdout.flush()

    worker_thread = threading.Thread(target=fetch_opensky_data)
    worker_thread.daemon = True
    worker_thread.start()

# Avviamo il worker all'avvio dell'app


# -------------------------------------------------
# AVVIO SERVER
# -------------------------------------------------
if __name__ == '__main__':
    
    try:
        start_http_server(8000)
        print("[MONITORING] Server metriche avviato sulla porta 8000", flush=True)
    except Exception as e:
        print(f"[MONITORING] Errore avvio Prometheus: {e}", flush=True)
    
    start_automatic_worker()


    event_thread = threading.Thread(target=listen_user_events)
    event_thread.daemon = True
    event_thread.start()

    app.run(host='0.0.0.0', port=5000,debug=False)
