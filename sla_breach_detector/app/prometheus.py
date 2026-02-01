import requests
import os
import sys

# 1. Usiamo le variabili d'ambiente (fondamentale per Kubernetes)
PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://prometheus-service:9090")
QUERY_ENDPOINT = "/api/v1/query"

def query_prometheus(promql):     # Esegue una query PromQL e isola il valore numerico
    
    try:
        # Costruzione dinamica dell'URL
        url = f"{PROMETHEUS_URL}{QUERY_ENDPOINT}"
        
        response = requests.get(
            url,
            params={"query": promql},
            timeout=5
        )

        if response.status_code != 200:
            print(f"[PROM] HTTP error {response.status_code}", file=sys.stdout)
            return None

        data = response.json()
        if data.get("status") != "success":
            return None

        result = data.get("data", {}).get("result", [])

        if not result:
            print(f"[PROM] Nessun dato per query: {promql}", file=sys.stdout)
            return [] # Restituiamo una lista vuota invece di None per sicurezza nel ciclo for

        
        # restituiamo l'intera lista 'result' che contiene tutti gli aeroporti.
        return result 

    except Exception as e:
        print(f"[PROM ERROR] Impossibile contattare Prometheus: {e}", file=sys.stdout)
        return [] # Restituiamo una lista vuota in caso di errore