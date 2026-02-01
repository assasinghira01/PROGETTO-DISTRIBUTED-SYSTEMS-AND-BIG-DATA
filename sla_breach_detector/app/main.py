import time
import yaml
import threading
from collections import deque
from datetime import datetime, timezone

from app.prometheus import query_prometheus
from app.notifier import send_breach_event
from app.route import start_api

# Path del file montato via ConfigMap Kubernetes
CONFIG_PATH = "/config/sla_config.yaml"

# Strutture dati dinamiche:
history = {}
breach_stats = {}

# [AGGIUNTO] Dizionario per ricordare l'ultimo orario dei dati visti
last_processed_timestamps = {}

def load_config():
    """Carica il file SLA dalla ConfigMap"""
    try:
        with open(CONFIG_PATH, "r") as f:
            return yaml.safe_load(f)
    except Exception as e:
        print(f"[INIT ERROR] Impossibile caricare config: {e}", flush=True)
        return None


def sla_worker(shared_config):
    print("[SLA] Worker SLA avviato correttamente", flush=True)

    while True:
        # Intervallo di controllo (supporta update via API)
        T_check = shared_config.get("check_interval_seconds", 60)
        T_scrape = shared_config.get("scrape_interval_seconds", 15)

        # Vincolo richiesto dal progetto
        if T_check < 5 * T_scrape:
            print("[SLA ERROR] T_check < 5 × T_scrape", flush=True)
            time.sleep(T_check)
            continue

        print(
            f"\n--- [WORKER] Ciclo SLA {datetime.now().strftime('%H:%M:%S')} ---",
            flush=True
        )

        for metric in shared_config.get("metrics", []):
            name = metric["name"]
            promql = metric["promql"]
            min_v = metric["min"]
            max_v = metric["max"]

            # Query Prometheus
            results = query_prometheus(promql)

            if not results:
                print(f"[PROM] Nessun dato per: {promql}", flush=True)
                continue

            for serie in results:
                labels = serie.get("metric", {})
                airport = labels.get("airport", "unknown")

                #Leggo anche il timestamp (indice 0) oltre al valore
                # serie["value"] è tipo [170982345.12, "25.5"]
                prom_ts = float(serie["value"][0])
                value = float(serie["value"][1])

                # Chiave unica (metrica, aeroporto)
                key = (name, airport)

                #Controllo se è un dato vecchio 
                if key in last_processed_timestamps and prom_ts <= last_processed_timestamps[key]:
                    # Salto questo giro perché il dato è identico a prima
                    continue

                # Aggiorno l'ultimo timestamp visto
                last_processed_timestamps[key] = prom_ts

                # --- Inizio logica SLA ---
                
                # Inizializzazione dinamica
                if key not in history:
                    history[key] = deque(maxlen=10)
                    breach_stats[key] = {
                        "below_min": 0,
                        "above_max": 0,
                        "total": 0
                    }

                history[key].append(value)

                below_count = sum(v < min_v for v in history[key])
                above_count = sum(v > max_v for v in history[key])

                timestamp = datetime.now(timezone.utc).isoformat()

                # --- LOGICA DI BREACH ---
                if above_count >= 3:
                    print(
                        f"[ALERT] SLA BREACH {name} su {airport} = {value}",
                        flush=True
                    )
                    
                    breach_stats[key]["above_max"] += 1
                    breach_stats[key]["total"] += 1

                    send_breach_event({
                        "timestamp": timestamp,
                        "metric": name,
                        "airport": airport,
                        "value": value,
                        "type": "ABOVE_MAX",
                        "threshold": max_v,
                        "count": above_count
                    })
                    
                    # Reset dopo alert
                    history[key].clear()

                elif below_count >= 3:
                    print(
                        f"[ALERT] SLA BREACH {name} su {airport} = {value}",
                        flush=True
                    )
                    
                    breach_stats[key]["below_min"] += 1
                    breach_stats[key]["total"] += 1

                    send_breach_event({
                        "timestamp": timestamp,
                        "metric": name,
                        "airport": airport,
                        "value": value,
                        "type": "BELOW_MIN",
                        "threshold": min_v,
                        "count": below_count
                    })
                    
                    # Reset dopo alert
                    history[key].clear()
                
        time.sleep(T_check)


if __name__ == "__main__":
    shared_config = load_config()

    if not shared_config:
        print("[FATAL] Impossibile avviare SLA senza configurazione", flush=True)
        exit(1)

    t = threading.Thread(
        target=sla_worker,
        args=(shared_config,),
        daemon=True
    )
    t.start()

    start_api(breach_stats, shared_config)
