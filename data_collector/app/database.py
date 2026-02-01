import psycopg2
import os
import time
import sys

# Configurazione DB
DB_HOST = os.getenv("DB_HOST", "data-db")
DB_NAME = os.getenv("DB_NAME", "data_db")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASS = os.getenv("DB_PASSWORD", "password")

def get_db_connection():
    # LA funzione lancia l'errore se fallisce, così init_db lo cattura
    return psycopg2.connect(
        host=DB_HOST,
        database=DB_NAME,
        user=DB_USER,
        password=DB_PASS
    )

def init_db():
    """
    BLOCCANTE: Non esce da questa funzione finché le tabelle non sono pronte.
    """
    conn = None
    print("[DB INIT]  In attesa del Database...", file=sys.stdout)
    sys.stdout.flush()

    # LOOP INFINITO finché non si connette
    while conn is None:
        try:
            conn = get_db_connection()
        except Exception as e:
            print(f"[DB INIT]  Database non pronto ({e}). Riprovo tra 2s...", file=sys.stdout)
            sys.stdout.flush()
            time.sleep(2)
    
    # Se siamo qui, il DB è connesso
    try:
        cur = conn.cursor()

        # 1. Tabella INTERESSI
        cur.execute("""
            CREATE TABLE IF NOT EXISTS interests (
                id SERIAL PRIMARY KEY,
                user_email VARCHAR(255) NOT NULL,
                airport_code VARCHAR(10) NOT NULL,
                high_value INTEGER,  
                low_value INTEGER,   
                UNIQUE(user_email, airport_code)
            );
        """)

        # 2. Tabella VOLI (Con unique_flight_id)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS flights (
                id SERIAL PRIMARY KEY,
                airport_code VARCHAR(10),
                flight_json TEXT,
                obs_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                unique_flight_id VARCHAR(255) UNIQUE
            );
        """)

        conn.commit()
        cur.close()
        conn.close()
        print("[DB] TABELLE CREATE/VERIFICATE CON SUCCESSO!", file=sys.stdout)
        sys.stdout.flush()
        
    except Exception as e:
        print(f"[DB] Errore fatale nella creazione tabelle: {e}", file=sys.stdout)
        sys.stdout.flush()
        # Se fallisce la query SQL, usciamo per far riavviare il container
        sys.exit(1)

        
def update_user_interests(email, new_airports):                   
   
    
    conn = get_db_connection()
    if conn:
        try:
            cur = conn.cursor()
            
            # 1. Puliamo l'input dell'utente       
            new_set = {a.upper().strip() for a in new_airports if a and a.strip()}

            # 2. Recuperiamo cosa c'è ADESSO nel DB per questo utente
            cur.execute("SELECT airport_code FROM interests WHERE user_email = %s", (email,))
            current_rows = cur.fetchall()
            current_set = {row[0] for row in current_rows}

            # 3. Calcoliamo le differenze (Logica degli Insiemi)
            to_delete = current_set - new_set   # C'erano prima, ma ora non ci sono più
            to_add = new_set - current_set      # Non c'erano, bisogna aggiungerli
            
            # 4. ESEGUIAMO LE CANCELLAZIONI (Solo di quelli rimossi)
            if to_delete:
                # Trasformiamo il set in una lista di tuple per la query
              
                delete_params = [(email, airport) for airport in to_delete]
                cur.executemany("DELETE FROM interests WHERE user_email = %s AND airport_code = %s", delete_params)

            # 5. ESEGUIAMO GLI INSERIMENTI (Solo di quelli nuovi)
            if to_add:
                # Inseriamo i nuovi. Le soglie saranno NULL di default.
                insert_params = [(email, airport) for airport in to_add]
                cur.executemany("INSERT INTO interests (user_email, airport_code) VALUES (%s, %s)", insert_params)

            # Nota: Quelli che sono sia in 'current_set' che in 'new_set' NON vengono toccati.
            # Quindi le loro soglie (high_value, low_value) rimangono salvate!

            conn.commit()
            cur.close()
            conn.close()
            return True

        except Exception as e:
            print(f"Errore update_user_interests: {e}")
            if conn: conn.rollback()
            return False
        finally:
        # Si assicura di liberare le risorse in ogni caso per evitare di saturare il database
            if cur:
                cur.close()
            if conn:
                conn.close()