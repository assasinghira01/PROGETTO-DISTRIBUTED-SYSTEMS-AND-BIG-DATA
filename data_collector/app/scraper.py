import time
import requests
import json
import sys
import threading
import os
from datetime import datetime
from confluent_kafka import Producer  # <--- AGGIUNTO PER KAFKA
from app.database import get_db_connection
from app.circuit_breaker import CircuitBreaker, CircuitBreakerOpenException # <--- AGGIUNTO PER BREAKER
from prometheus_client import start_http_server, Counter, Gauge

# --- CONFIGURAZIONE MONITORING ---

NODE_NAME = os.getenv('K8S_NODE_NAME', 'local-machine')
SERVICE_NAME = "data-collector"

# 1. COUNTER: e
API_REQUESTS = Counter(
    'opensky_api_requests_total', 
    'conte le richieste alle API OpenSky',
    ['service', 'node', 'status']
)

# 2. GAUGE: 
COLLECTION_TIME = Gauge(
    'collection_duration_seconds', 
    'Tempo impiegato per il download dei dati di un areoporto',
    ['service', 'node', 'airport']
)


# --- CREDENZIALI ---
CLIENT_ID = 'antonio01-api-client'
CLIENT_SECRET = 'zcbzlp22LdNFfVS2DLddDCsrXdhtpTYu'

# --- URL ---
URL_TOKEN = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"
URL_ARRIVAL = "https://opensky-network.org/api/flights/arrival"
URL_DEPARTURE = "https://opensky-network.org/api/flights/departure"

# --- CONFIGURAZIONE KAFKA SS
KAFKA_TOPIC = "to-alert-system"
KAFKA_CONF = {
    'bootstrap.servers':'kafka:9092',
    'client.id': 'data-collector-producer',
      'acks': 0,        # fire-and-forget
    'retries': 0      # NESSUN retry mi garantisce At-Most-Once
}

# --- CONFIGURAZIONE CIRCUIT BREAKER 

opensky_breaker = CircuitBreaker(
    failure_threshold=3, 
    recovery_timeout=300,  
    expected_exception=Exception
)

# --- POLLING E RATE LIMIT ---
POLL_INTERVAL =  int(os.getenv('POLL_INTERVAL_SECONDS', '200'))   #10 minuti di default
API_CALL_DELAY = int(os.getenv('API_CALL_DELAY', '2'))  # delay tra chiamate API (secondi)

# --- CACHE TOKEN ---
cached_token = None
token_expiry_ts = 0  # serve a sapere quando il token OAuth2 scade, senza dover richiederlo a ogni ciclo


def debug_log(msg):
    t_id = threading.get_ident()
    print(f"[DEBUG][Thread-{t_id}] {msg}", file=sys.stdout)
    sys.stdout.flush()
    


# --- FUNZIONI KAFKA 
def delivery_report(err, msg):
    if err is not None:
        debug_log(f"Kafka Error: {err}")

_producer = None
def get_kafka_producer():
    global _producer
    if _producer: return _producer
    try:
        _producer = Producer(KAFKA_CONF)
        debug_log("Kafka Producer pronto")
        return _producer
    except Exception as e:
        debug_log(f"Kafka non disponibile: {e}")
        return None

# --- TOKEN ---
def get_access_token():        #Restituisce una tupla (access_token, expires_in) o (None, None) in caso di errore.
                               #Manteniamo la chiamata al token isolata: get_valid_token() gestirà la cache.
    try:
        payload = {'grant_type': 'client_credentials', 'client_id': CLIENT_ID, 'client_secret': CLIENT_SECRET}
        r = requests.post(URL_TOKEN, data=payload, timeout=10)
        if r.status_code == 200:
            data = r.json()
            token = data.get('access_token')
            expires_in = data.get('expires_in', None)  # secondi, se presente
            return token, expires_in
        else:
            debug_log(f"Errore Token: {r.status_code}")
            return None, None
    except Exception as e:
        debug_log(f"Eccezione Token: {e}")
        return None, None

def get_valid_token():                                           
    
    global cached_token, token_expiry_ts
    now = time.time()

    # Se abbiamo un token e non è scaduto, lo riusiamo
    if cached_token and now < token_expiry_ts:
        return cached_token

    # Altrimenti richiediamo un nuovo token
    token, expires_in = get_access_token()
    if not token:
        return None

    # Calcoliamo la scadenza con margine di sicurezza
    if expires_in:
        # expiry in secondi fornito dall'endpoint
        token_expiry_ts = now + int(expires_in) - 60  # margin 60s
    else:
        # fallback: OpenSky dice ~30 minuti => usiamo 29 minuti
        token_expiry_ts = now + (29 * 60)

    cached_token = token
    debug_log("Token ottenuto e cachato (scadenza stimata {}).".format(datetime.utcfromtimestamp(token_expiry_ts).isoformat()))
    return cached_token

# --- WRAPPER PER CIRCUIT BREAKER  ---
def safe_opensky_call(url, params, headers):
    r = requests.get(url, params=params, headers=headers, timeout=15)
    if r.status_code == 200:
        return r.json()
    
    if r.status_code == 404:
        debug_log(f"OpenSky: Nessun volo di tipo {params.get('type', 'UNKNOWN')} trovato per {params['airport']} (404).")
        return []
    
    # Se riceviamo 429 (Too Many Requests) o 5xx, lanciamo eccezione per il Breaker
    if r.status_code in (429, 500, 502, 503):
        # È utile loggare header rate limit se presente
        retry_after = r.headers.get('X-Rate-Limit-Retry-After-Seconds') or r.headers.get('Retry-After')
        debug_log(f"OpenSky returned {r.status_code} for {params.get('airport')} - retry_after={retry_after}")
        raise Exception(f"OpenSky error {r.status_code}")
    return []

# --- WORKER PRINCIPALE  ---
def fetch_opensky_data():
    debug_log("WORKER AVVIATO. Entro nel loop.")
    
    while True:
        try:
            debug_log("--- Inizio Ciclo ---")
            
            # 1. Recupero aeroporti 
            conn = get_db_connection()
            if not conn:
                time.sleep(5)
                continue
            cur = conn.cursor()
            cur.execute("SELECT DISTINCT airport_code FROM interests")
            airports = [row[0] for row in cur.fetchall()]
            cur.close()
            conn.close()

            if not airports:
                debug_log("Nessun aeroporto. aspetto 30s.")
                time.sleep(30)
                continue

            # 2. Token (usa cache + gestione scadenza)
            token = get_valid_token()
            if not token:
                debug_log("Fallimento Auth. Riprovo tra 2 minuti.")
                time.sleep(120)
                continue

            headers = {'Authorization': f'Bearer {token}'}
            kafka = get_kafka_producer() # Prendo il producer
            
            now_ts = int(time.time())

            end_ts = now_ts - 86400         
            begin_ts = end_ts - 86400       
           

            for airport in airports:
                start_time = time.time() # Inizia a misurare qui
                flights_found = []
                api_success = False
                debug_log(f"Analizzo {airport}...")

                # --- 3. CHIAMATE API ---
                try:
                    params = {"airport": airport, "begin": begin_ts, "end": end_ts, "type": "ARRIVAL"}
                                  
                    # Chiamo ARRIVI tramite Breaker
                    arrivals = opensky_breaker.call(safe_opensky_call, URL_ARRIVAL, params, headers)
                    for f in arrivals:
                        f['type'] = 'ARRIVAL'
                        flights_found.append(f)
                    
                    # Rispetto rate limit tra chiamate
                    time.sleep(API_CALL_DELAY)
                    
                    # Chiamo PARTENZE tramite Breaker
                    params["type"] = "DEPARTURE"
                
                    departures = opensky_breaker.call(safe_opensky_call, URL_DEPARTURE, params, headers)
                    for f in departures:
                        f['type'] = 'DEPARTURE'
                        flights_found.append(f)

                    api_success = True
                    # Incrementa Counter successo
                    API_REQUESTS.labels(service=SERVICE_NAME, node=NODE_NAME, status='success').inc()

                except CircuitBreakerOpenException:
                    debug_log("CIRCUIT IS OPEN. Salto chiamata API.")
                    # Registriamo il salto per il monitoraggio
                    API_REQUESTS.labels(service=SERVICE_NAME, node=NODE_NAME, status='circuit_open').inc()
                    # continuiamo con il prossimo aeroporto (non break dell'intero ciclo)
                    continue

                except Exception as e:
                    # Incrementa Counter errore
                    API_REQUESTS.labels(service=SERVICE_NAME, node=NODE_NAME, status='error').inc()
                    debug_log(f"Errore API (Failure count: {opensky_breaker.failure_count}): {e}")

                # --- REGISTRAZIONE GAUGE 
                duration = time.time() - start_time
                COLLECTION_TIME.labels(service=SERVICE_NAME, node=NODE_NAME, airport=airport).set(duration)

                # --- 4. SALVATAGGIO DB ---
                saved_count = 0
                if flights_found:
                    conn = get_db_connection()
                    cur = conn.cursor()
                    for f in flights_found:
                        unique_id = f"{f.get('icao24')}_{f.get('lastSeen')}_{f.get('type')}"
                        try:
                            cur.execute("""
                                INSERT INTO flights (airport_code, flight_json, obs_time, unique_flight_id)
                                VALUES (%s, %s, %s, %s)
                                ON CONFLICT (unique_flight_id) DO NOTHING
                            """, (airport, json.dumps(f), datetime.utcnow(), unique_id))
                            if cur.rowcount > 0: saved_count += 1
                        except Exception as e:
                            debug_log(f"Errore SQL: {e}")
                    conn.commit()
                    cur.close()
                    conn.close()

                debug_log(f"Salvati {saved_count} su {len(flights_found)} trovati.")

                # --- 5. INVIO KAFKA ---
                if kafka and api_success :
                    msg_payload = {
                        "airport": airport,
                        "total": len(flights_found),
                        "new": saved_count,
                        "timestamp": time.time()
                    }
                    try:
                       
                        kafka.produce(KAFKA_TOPIC, value=json.dumps(msg_payload).encode('utf-8'), callback=delivery_report)
                        kafka.poll(0)
                        debug_log("Inviato a Kafka")
                    except Exception as kerr:
                        debug_log(f"Errore Kafka: {kerr}")

                # piccolo delay tra aeroporti per non creare burst
                time.sleep(2)

            # Flush Kafka a fine ciclo aeroporti
            if kafka: kafka.flush(timeout=2)

        except Exception as e:
            debug_log(f"ERRORE CRITICO: {e}")

        
        debug_log(f"Fine ciclo. aspetto {POLL_INTERVAL} secondi...") 
        time.sleep(POLL_INTERVAL)
