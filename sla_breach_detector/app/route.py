from flask import Flask, jsonify, request
import sys

def start_api(breach_stats, shared_config):
    
    app = Flask(__name__)

    @app.route("/config", methods=["GET"])

    def get_config():

       #  Restituisce la configurazione attualmente attiva in memoria.
        
        return jsonify({
            "status": "success",
            "config": shared_config

        }),200

   
    @app.route("/stats", methods=["GET"])
    def get_stats():
        
    #Breach stats: Restituisce il contatore delle violazioni dall'avvio.
        
        formatted_stats = {
        f"{key[0]} [{key[1]}]": value 
        for key, value in breach_stats.items()
    }
        return jsonify({
            "status": "success",
            "data": formatted_stats
        }),200
    
    
    @app.route("/config", methods=["PUT"])
    def update_config():
        
        new_data = request.get_json()
        
        # Controllo base payload
        if not new_data:
            return jsonify({"status": "error", "message": "Payload JSON mancante"}), 400

        # Impediamo esplicitamente di toccare parametri che dipendono da Prometheus
        forbidden_keys = ["scrape_interval_seconds", "prometheus_url", "kafka_broker"]
        for key in forbidden_keys:
            if key in new_data:
                return jsonify({
                    "status": "error", 
                    "message": f"Il campo '{key}' è IMMUTABILE via API. Dipende dall'infrastruttura esterna."
                }), 400

        # Validazione check_interval_seconds
        # se c'è (opzionale) deve essere corretto.
        if "check_interval_seconds" in new_data:
            interval = new_data.get("check_interval_seconds")
            if not isinstance(interval, (int, float)) or interval <= 0:
                 return jsonify({"status": "error", "message": "'check_interval_seconds' deve essere un numero positivo"}), 400

        # 3. Validazione Lista Metriche (se presente)
        if "metrics" in new_data:
            metrics_list = new_data.get("metrics")
            if not isinstance(metrics_list, list):
                return jsonify({"status": "error", "message": "'metrics' deve essere una lista"}), 400
            
            if len(metrics_list) == 0:
                return jsonify({"status": "error", "message": "La lista 'metrics' non può essere vuota"}), 400

            # 4. Validazione profonda di ogni metrica
            required_fields = ["name", "promql", "min", "max"]
            
            for i, m in enumerate(metrics_list):
                # A. Controllo esistenza chiavi
                for field in required_fields:
                    if field not in m:
                        return jsonify({
                            "status": "error",
                            "message": f"Metrica #{i+1}: manca il campo '{field}'"
                        }), 400
                
                # B. Controllo TIPO e VALORE dei campi Stringa
                if not isinstance(m["name"], str) or not m["name"].strip():
                    return jsonify({
                        "status": "error", 
                        "message": f"Metrica #{i+1}: 'name' deve essere una stringa non vuota"
                    }), 400
                
                # Se la stringa contiene solo numeri la rifiutiamo.
                if m["name"].isdigit():
                    return jsonify({
                        "status": "error", 
                        "message": f"Metrica #{i+1}: 'name' ('{m['name']}') non può essere solo numerico."
                    }), 400
                    
                if not isinstance(m["promql"], str) or not m["promql"].strip():
                    return jsonify({
                        "status": "error", 
                        "message": f"Metrica #{i+1}: 'promql' deve essere una stringa non vuota"
                    }), 400

                # Se la stringa contiene solo numeri (es. "344"), la rifiutiamo.
                if m["promql"].isdigit():
                    return jsonify({
                        "status": "error", 
                        "message": f"Metrica #{i+1}: 'promql' ('{m['promql']}') non può essere solo numerico."
                    }), 400

                # C. Controllo TIPO e VALORE dei campi Numerici
                # Nota: isinstance(True, int) è True in Python, quindi escludiamo i booleani
                if type(m["min"]) not in [int, float] or type(m["max"]) not in [int, float]:
                    return jsonify({
                        "status": "error", 
                        "message": f"Metrica #{i+1}: 'min' e 'max' devono essere numeri"
                    }), 400

                # D. Controllo Logico (Min < Max)
                if m["min"] >= m["max"]:
                    return jsonify({
                        "status": "error", 
                        "message": f"Metrica #{i+1}: 'min' ({m['min']}) deve essere minore di 'max' ({m['max']})"
                    }), 400

        try:
            # Aggiornamento (Merge)
            # Usiamo .update() invece di .clear() per non cancellare i parametri 
            # infrastrutturali (come scrape_interval) che abbiamo protetto sopra.
            shared_config.update(new_data)
            
            print("[API] Nuova configurazione validata e applicata.", file=sys.stdout)
            return jsonify({
                "status": "success", 
                "message": "Configurazione aggiornata correttamente"
            }), 200
        except Exception as e:
            return jsonify({"status": "error", "message": str(e)}), 500


    print("[API] SLA REST API in ascolto sulla porta 8002", file=sys.stdout)
    
    # use_reloader=False è importante quando Flask gira in un thread secondario perche ne evita il crush
    app.run(host="0.0.0.0", port=8002, debug=False, use_reloader=False) 
   