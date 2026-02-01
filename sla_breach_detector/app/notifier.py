import json
import sys
import os
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

# Configurazione coerente 
KAFKA_BROKER = 'kafka:9092'
TOPIC_SLA = 'to-notifier'  # usiamo lo stesso topic del notification_system

ADMIN_EMAIL = os.getenv('ADMIN_EMAIL', 'admin@sla-system.com')

def ensure_topic_exists(topic_name):
    """
    Controlla se il topic esiste. Se non c'è, lo crea.
    Coerente con Alert System e Notifier System.
    """
    print(f"[INIT] Controllo esistenza topic '{topic_name}'...", file=sys.stdout)
    admin_client = AdminClient({'bootstrap.servers': KAFKA_BROKER})
    
    # Definiamo il nuovo topic (1 partizione, 1 replica come gli altri)
    topic_list = [NewTopic(topic_name, num_partitions=1, replication_factor=1)]

    # Proviamo a crearlo
    fs = admin_client.create_topics(topic_list)

    for topic, f in fs.items():
        try:
            f.result() # Aspetta la creazione
            print(f"[INIT] Topic '{topic}' creato con successo!", file=sys.stdout)
        except Exception as e:
            # Se esiste già (errore comune), lo ignoriamo e proseguiamo
            pass

class KafkaNotifier:
    def __init__(self):
        # Assicuriamoci che il topic esista prima di inizializzare il producer
        ensure_topic_exists(TOPIC_SLA)
        
        self.producer = Producer({
            'bootstrap.servers': KAFKA_BROKER,
            'client.id': 'sla-detector'
        })
        print(f"[NOTIFIER] Producer pronto per '{TOPIC_SLA}'", file=sys.stdout)

    def delivery_report(self, err, msg):
        """ Callback per confermare l'invio """
        if err is not None:
            print(f"[NOTIFIER ERROR] Consegna fallita: {err}", file=sys.stdout)
        else:

            print(f"[NOTIFIER] Messaggio inviato a {msg.topic()}", file=sys.stdout)
            pass

    def send_breach_event(self, event_data):
        try:
              # Formattiamo il messaggio per il Notification System ---
            
            msg_body = (
                f"⚠️ SLA BREACH REPORT ⚠️\n"
                f"----------------------------------\n"
                f"TIMESTAMP:   {event_data.get('timestamp')}\n"
                f"METRICA:     {event_data.get('metric')}\n"
                f"AEROPORTO:   {event_data.get('airport')}\n"
                f"VALORE:      {event_data.get('value')}\n"
                f"SOGLIA:      {event_data.get('threshold')}\n"
                f"VIOLAZIONI:  {event_data.get('count')}\n"
                f"----------------------------------"
            )

            # Costruiamo il pacchetto JSON che il Notification System si aspetta
            payload_cont = {
                "email": ADMIN_EMAIL,          # Destinatario
                "airport": event_data.get('airport', 'SYSTEM'),
                "message": msg_body,           # Il report formattato
                
                # Passiamo anche 
                "current_flights": event_data.get('value'), 
                "threshold": event_data.get('threshold')
            }

            payload = json.dumps(payload_cont).encode('utf-8')

            self.producer.produce(
                TOPIC_SLA, 
                value=payload, 
                callback=self.delivery_report
            )
            self.producer.flush()
            print(f"[SLA] Evento Breach inviato al Notification System", file=sys.stdout)
        except Exception as e:
            print(f"[NOTIFIER ERROR] Errore nell'invio: {e}", file=sys.stdout)

# Istanza globale
_notifier = KafkaNotifier()

def send_breach_event(event_data):
    _notifier.send_breach_event(event_data)