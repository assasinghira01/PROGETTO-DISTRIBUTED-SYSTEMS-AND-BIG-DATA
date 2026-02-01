from flask import Flask, request, jsonify
from app.database import get_db_connection
from kafka import KafkaProducer
import json

app = Flask(__name__)


@app.route('/register', methods=['POST'])
def register_user():
    data = request.json or {}
    
    # 1. Recupero e pulizia dei dati
    email = data.get('email', '').strip().lower()
    nome= data.get('nome', '').strip()
    cognome = data.get('cognome', '').strip()
    codice_fiscale = data.get('codice_fiscale', '').strip().upper() # CF sempre maiuscolo
    
    # 2. Controllo di presenza per TUTTI e 4 i campi
    required_map = {
        "email": email,
        "nome": nome,
        "cognome": cognome,
        "codice_fiscale": codice_fiscale
    }
    
    missing_fields = [key for key, value in required_map.items() if not value]
    
    if missing_fields:
        return jsonify({
            "status": "error",
            "message": f"Campi obbligatori mancanti o vuoti: {', '.join(missing_fields)}"
        }), 400
    
    if "@" not in email or "." not in email:
        return jsonify({"status": "error: Indirizzo email non valido (l'indirizzo deve avere la seguente forma email@esempio.it)"
                        }), 400
    
    if len(nome) < 3 or nome.isdigit():
        return jsonify({"status": "error : nome non valido (minimo 4 lettere)"}), 400
        
    if len(cognome) < 3 or cognome.isdigit():
        return jsonify({"status": "error : Cognome non valido (minimo 4 lettere)"}), 400
    
    if len(codice_fiscale) != 8:
        return jsonify({"status": "error : Il Codice Fiscale deve essere di 8 caratteri"}), 400
    
    # 3. Operazioni sul Database
    conn = get_db_connection()
    if not conn:
        return jsonify({"status": "error", "message": "Errore di connessione al database"}), 500

    try:
        with conn.cursor() as cur:
            # Controllo se Email o Codice Fiscale esistono già
            cur.execute(
                "SELECT email, codice_fiscale FROM users WHERE email = %s OR codice_fiscale = %s",
                (email, codice_fiscale)
            )
            existing_user = cur.fetchone()
            
            if existing_user:
                msg = "Email già registrata" if existing_user[0] == email else "Codice Fiscale già registrato"
                return jsonify({"status": "error", "message": msg}), 409

            # Inserimento completo
            query = """
                INSERT INTO users (email, nome, cognome, codice_fiscale) 
                VALUES (%s, %s, %s, %s)
            """
            cur.execute(query, (email, nome, cognome, codice_fiscale))
            conn.commit()
            
            return jsonify({
                "status": "success",
                "message": f"Utente {email} registrato correttamente!"
            }), 201

    except Exception as e:
        conn.rollback()
        return jsonify({"status": "error", "message": f"Errore DB: {str(e)}"}), 500
    finally:
        conn.close()

@app.route('/user/<email>', methods=['DELETE'])
def delete_user(email):
    # 1. Cancellazione dal Database locale (User DB)
    conn = get_db_connection()
    if conn:
        try:
            cur = conn.cursor()
            cur.execute("DELETE FROM users WHERE email = %s", (email,))
            deleted_rows = cur.rowcount
            conn.commit()
            cur.close()
            conn.close()

            if deleted_rows == 0:
                return jsonify({"error": f"L'utente {email} non esiste nel database"}), 404
            
        except Exception as e:
            return jsonify({"error": f"Errore DB: {str(e)}"}), 500
    else:
        return jsonify({"error": "Connessione DB fallita"}), 500

    # 2. INVIO EVENTO SU KAFKA (Dentro la funzione per evitare crash all'avvio)
    try:
        # Inizializziamo il producer 
        producer = KafkaProducer(
            bootstrap_servers=['kafka:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            # Diamo un timeout piccolo per non bloccare Flask se Kafka è giù
            max_block_ms=2000 
        )
        
        event = {"action": "DELETE_USER", "email": email}
        producer.send('user-events', event)
        producer.flush() # Forza l'invio prima di chiudere
        producer.close() # Chiudiamo per liberare risorse
        
        return jsonify({"message": f"Utente {email} cancellato e sincronizzato via Kafka"}), 200

    except Exception as e:
        # Se Kafka fallisce, l'utente è comunque cancellato dal DB locale
        # avvisiamo nel log che la sincronizzazione è fallita
        print(f"[KAFKA ERROR] Impossibile notificare la cancellazione: {e}")
        return jsonify({
            "message": f"Utente {email} cancellato localmente, ma errore sincronizzazione Kafka.",
            "warning": str(e)
        }), 200

# Utility per vedere gli utenti (Debug)
@app.route('/users', methods=['GET'])
def list_users():
    conn = get_db_connection()
    if conn:
        cur = conn.cursor()
        cur.execute("SELECT email, nome, cognome, codice_fiscale FROM users")
        rows = cur.fetchall()
        cur.close()
        conn.close()
        return jsonify(rows), 200
    return jsonify([]), 500