
import json
from datetime import datetime, timedelta
from flask import Flask, request, jsonify


# Importiamo le funzioni dai moduli
from app.database import get_db_connection, update_user_interests
from app.grpc_client import check_user_exists_grpc

app = Flask(__name__)
app.json.sort_keys = False

# -------------------------------------------------
# 1) ATTIVAZIONE MONITORAGGIO 
# -------------------------------------------------
@app.route('/monitor', methods=['POST'])
def add_interests():
    from app.main import start_automatic_worker
    data = request.json or {}
    email = data.get('email')
    raw_airports = data.get('airports') 
    high_val = data.get('high_value')
    low_val = data.get('low_value')

    # 1. Validazione campi obbligatori
    if not email or raw_airports is None:
        return jsonify({"error": "Dati mancanti: 'email' e 'airports' sono obbligatori"}), 400

    if isinstance(raw_airports, str):
        raw_airports = [raw_airports]
    
    if not isinstance(raw_airports, list):
        return jsonify({"error": "'airports' deve essere una lista"}), 400

    # 2. logica di scarto e identificazione
    clean_airports = []
    discarded_airports = []

    for a in raw_airports:
        if a and isinstance(a, str):
            code = a.upper().strip()
            if len(code) == 4  and code.isalpha() :
                clean_airports.append(code)
            else:
                discarded_airports.append(a)
        else:
            discarded_airports.append(str(a))
            
    # 3 se tutti i codici sono invalidi (o la lista è vuota []), ci fermiamo qui
    if len(clean_airports) == 0:
        msg = "Nessun aeroporto valido fornito."
        if discarded_airports:
            msg += f" Codici scartati: {discarded_airports}. ogni codice deve essere di 4 caratteri."
            
        return jsonify({
            "status": "error",
            "message": msg,
        }), 400

    # 4. Validazione Soglie
    if high_val is not None and low_val is not None:
        try:
            h = int(high_val)
            l = int(low_val)
            
            if  h < 0 or l < 0:
                return jsonify({"error": "Le soglie non possono essere valori negativi"}), 400
            if int(h) <= int(l):
                return jsonify({"error": "high_value deve essere maggiore di low_value"}), 400
        except ValueError:
            return jsonify({"error": "Le soglie devono essere numeri"}), 400

    # 5. Verifica gRPC
    if not check_user_exists_grpc(email):
        return jsonify({"error": "Utente non registrato!"}), 404

    # 6. Operazione Database
    conn = get_db_connection()
    cur = None
    if not conn:
        return jsonify({"error": "Errore connessione DB"}), 500

    try:
        cur = conn.cursor()
        for airport_code in clean_airports:
            cur.execute("""
                INSERT INTO interests (user_email, airport_code, high_value, low_value)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (user_email, airport_code) 
                DO UPDATE SET 
                    high_value = EXCLUDED.high_value,
                    low_value = EXCLUDED.low_value
            """, (email, airport_code, high_val, low_val))
        
        conn.commit()
        #start_automatic_worker()

        # 7. risposta 
        response_data = {
            "added_airports": clean_airports,
            "message": f"Monitoraggio configurato per {len(clean_airports)} aeroporti.",
            "status": "success"
        }

        #  campi extra solo se ci sono stati scarti
        if discarded_airports:
            response_data["discarded_airports"] = discarded_airports
            response_data["warning"] = "codice scartato, ogni codice deve essere di 4 caratteri."

        return jsonify(response_data), 201

    except Exception as e:
        print(f"Errore POST interests: {e}")
        if conn: conn.rollback()
        return jsonify({"error": "Errore durante il salvataggio"}), 500
    finally:
        if cur: cur.close()
        if conn: conn.close()


# -------------------------------------------------------
# aggiorna aereoporti di interesse
# Serve per CAMBIARE LA LISTA (Logica intelligente: toglie vecchi, mette nuovi, tiene soglie)
# ---------------------------------------------------------
@app.route('/monitor', methods=['PUT'])
def update_monitor_list():
    from app.main import start_automatic_worker
    data = request.json or {}
    email = data.get('email')
    new_airports = data.get('airports')

    # 1. Validazione campi
    if not email or new_airports is None:
        return jsonify({"error": "Dati mancanti: 'email' e 'airports' sono obbligatori"}), 400
    
    if not isinstance(new_airports, list):
        return jsonify({"error": "Il campo 'airports' deve essere una lista"}), 400
    
    # 2. Pulizia 
    clean_airports = []
    discarded_airports = []

    for a in new_airports:
        if a and isinstance(a, str):
            code = a.upper().strip()
            if len(code) == 4 and code.isalpha() :
                clean_airports.append(code)
            else:
                discarded_airports.append(a)
        else:
            discarded_airports.append(str(a))

    # 3. Controllo gRPC 
    if not check_user_exists_grpc(email):
         return jsonify({"error": "Utente non registrato"}), 404

    # 4 logica di gestione

    if len(new_airports) > 0 and len(clean_airports) == 0:
        # L'utente ha scritto un codice sbagliato
        # non si aggiorna il DB così l'utente non perde i dati vecchi per un errore
        return jsonify({
            "status": "error",
            "message": "nessun codice valido, ogni codice deve essere di 4 caratteri",
            "invalid_codes": discarded_airports,
            "current_list": []
        }), 400

    # Se arriviamo qui, o la lista è valida o l'utente ha inviato [] per annullare il monitoraggio
    success = update_user_interests(email, clean_airports)
    
    if not success:
        return jsonify({"error": "Errore tecnico durante l'aggiornamento del DB"}), 500

    if len(clean_airports) > 0:
        #start_automatic_worker()
        
        response_data = {
            "added_airports": clean_airports,
            "message": f"Monitoraggio configurato per {len(clean_airports)} aeroporti.",
            "status": "success"
        }

        #  campi extra solo se ci sono stati scarti
        if discarded_airports:
            response_data["discarded_airports"] = discarded_airports
            response_data["warning"] = "codice scartato, ogni codice deve essere di 4 caratteri."

        return jsonify(response_data), 200
    
    else:
        # caso di annullamento []
        return jsonify({
            "status": "success",
            "message": "Monitoraggio disattivato con successo.",
            "current_list": []
        }), 200

# -------------------------------------------------
# 2) ULTIMO VOLO 
# -------------------------------------------------
@app.route('/flights/last', methods=['GET'])
def get_last_flight():
    airport = request.args.get('airport')
    flight_type = request.args.get('type')

    if not airport:
        return jsonify({"error": "Parametro 'airport' mancante"}), 400

    airport = airport.upper()

    conn = get_db_connection()
    try:
        cur = conn.cursor()
        
        cur.execute("""
            SELECT flight_json, obs_time
            FROM flights
            WHERE airport_code = %s
            ORDER BY obs_time DESC
            LIMIT 50
        """, (airport,))
        
        rows = cur.fetchall()
        cur.close()
        conn.close()

        if not rows:
            return jsonify({"message": "Nessun volo trovato"}), 404

        for row in rows:
            json_str, time_val = row
            flight_data = json.loads(json_str)
            
            if not flight_type or flight_data.get('type') == flight_type:
                return jsonify({
                    "airport": airport,
                    "type": flight_data.get('type'),
                    "flight": flight_data,
                    "time": time_val
                }), 200

        return jsonify({"message": "Nessun volo del tipo richiesto trovato di recente"}), 404

    except Exception as e:
        return jsonify({"error": str(e)}), 500


# -------------------------------------------------
# 3) MEDIA VOLI 
# -------------------------------------------------
@app.route('/flights/average', methods=['GET'])
def get_average():
    airport = request.args.get('airport')
    flight_type = request.args.get('type')
    days = int(request.args.get('days', 7))

    if not airport:
        return jsonify({"error": "Parametro 'airport' mancante"}), 400

    airport = airport.upper()
    limit_date = datetime.now() - timedelta(days=days)

    conn = get_db_connection()
    try:
        cur = conn.cursor()
        
        cur.execute("""
            SELECT flight_json
            FROM flights
            WHERE airport_code = %s AND obs_time >= %s
        """, (airport, limit_date))
        
        rows = cur.fetchall()
        cur.close()
        conn.close()

        total_flights = 0
        
        for row in rows:
            flight_data = json.loads(row[0])
            
            if not flight_type or flight_data.get('type') == flight_type:
                total_flights += 1

        average = round(total_flights / days, 2) if days > 0 else 0

        return jsonify({
            "airport": airport,
            "days": days,
            "type": flight_type or "ALL",
            "total_flights": total_flights,
            "average_flights_per_day": average
        }), 200

    except Exception as e:
        return jsonify({"error": str(e)}), 500
