import psycopg2
import os
import time
import sys

# Configurazione DB 
DB_HOST = os.getenv("DB_HOST", "user-db")
DB_NAME = os.getenv("DB_NAME", "user_db")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASS = os.getenv("DB_PASSWORD", "password")

def get_db_connection():
    return psycopg2.connect(
        host=DB_HOST,
        database=DB_NAME,
        user=DB_USER,
        password=DB_PASS
    )

def init_db():
    """
    BLOCCANTE: Attende il DB e crea la tabella USERS.
    """
    conn = None
    print("[USER-MGR INIT] In attesa del Database...", file=sys.stdout)
    sys.stdout.flush()

    # Retry infinito finché il DB non risponde
    while conn is None:
        try:
            conn = get_db_connection()
        except Exception as e:
            print(f"[USER-MGR INIT] DB non pronto ({e}). Riprovo tra 2s...", file=sys.stdout)
            sys.stdout.flush()
            time.sleep(2)
    
    try:
        cur = conn.cursor()
        
        # --- CREAZIONE TABELLA USERS ---
        cur.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id SERIAL PRIMARY KEY,
                email VARCHAR(255) UNIQUE NOT NULL,
                nome VARCHAR(100),
                cognome VARCHAR(100),
                codice_fiscale VARCHAR(16) UNIQUE NOT NULL
            );
        """)
        
        conn.commit()
        cur.close()
        conn.close()
        print(" [DB] Tabella USERS pronta!", file=sys.stdout)
        sys.stdout.flush()

    except Exception as e:
        print(f"[DB] Errore creazione tabella: {e}", file=sys.stdout)
        sys.exit(1)