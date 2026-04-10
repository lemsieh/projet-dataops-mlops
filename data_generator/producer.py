import os
import json
import time
import random
import psycopg2
from datetime import datetime, timedelta, timezone
from confluent_kafka import Producer

# =============================================================================
# Configuration Kafka
# =============================================================================
# Récupère l'adresse du broker Kafka depuis les variables d'environnement ou utilise localhost:9092 par défaut
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')
# Nom du topic Kafka où les données d'humidité du sol seront publiées
TOPIC = 'soil_moisture'

# =============================================================================
# Configuration Base de Données (pour récupérer le dernier timestamp)
# =============================================================================
# Récupération des identifiants de connexion depuis les variables d'environnement
DB_HOST = os.getenv('DB_HOST', 'postgres')
DB_NAME = os.getenv('DB_NAME', 'airflow')
DB_USER = os.getenv('DB_USER', 'airflow')
DB_PASSWORD = os.getenv('DB_PASSWORD', 'airflow')

def delivery_report(err, msg):
    """
    Fonction de rappel (callback) appelée une fois pour chaque message produit
    pour indiquer le résultat de la livraison.
    
    Args:
        err: Objet d'erreur Kafka (None si succès)
        msg: L'objet message Kafka
    """
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        # Si le message est délivré avec succès, on ne fait rien (ou on pourrait loguer)
        pass # print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

def get_latest_timestamp():
    """
    Se connecte à PostgreSQL pour récupérer le dernier timestamp enregistré.
    Si la table n'existe pas ou est vide, retourne la date d'il y a 60 jours.
    Cela permet de faire du 'backfill' (rattrapage) si le simulateur a été arrêté.
    """
    print("Checking database for previous data...")
    retries = 5  # Nombre de tentatives de connexion
    
    while retries > 0:
        try:
            # Tentative de connexion à la base de données
            conn = psycopg2.connect(
                host=DB_HOST,
                database=DB_NAME,
                user=DB_USER,
                password=DB_PASSWORD
            )
            cur = conn.cursor()
            
            # Vérifie si la table 'raw_soil_moisture' existe dans le schéma public
            cur.execute("SELECT EXISTS (SELECT FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'raw_soil_moisture');")
            exists = cur.fetchone()[0]
            
            if exists:
                # Si la table existe, on récupère la date la plus récente
                cur.execute("SELECT MAX(timestamp) FROM raw_soil_moisture;")
                res = cur.fetchone()
                if res and res[0] is not None:
                    latest = res[0]
                    # On s'assure que la date soit 'naive' (sans fuseau horaire) pour faciliter les comparaisons
                    if latest.tzinfo is not None:
                        latest = latest.replace(tzinfo=None)
                    conn.close()
                    print(f"Found existing data. Resuming from: {latest}")
                    return latest
            
            conn.close()
            # Si pas de données trouvées, on commence à partir de 2 mois auparavant
            print("No existing data found in database. Starting from 2 months ago.")
            return datetime.now() - timedelta(days=60)
            
        except psycopg2.OperationalError as e:
            # Gestion des erreurs de connexion (ex: base non prête au démarrage)
            print(f"Database not ready yet, retrying... ({e})")
            retries -= 1
            time.sleep(5)  # Attente avant nouvelle tentative
        except Exception as e:
            # Gestion des autres erreurs imprévues
            print(f"Error fetching latest timestamp: {e}")
            break
            
    # Valeur par défaut si toutes les tentatives échouent
    print("Could not fetch from database. Starting from 2 months ago.")
    return datetime.now() - timedelta(days=60)

def main():
    """
    Fonction principale du simulateur.
    Génère des données d'humidité du sol et les envoie à Kafka.
    Fonctionne en mode 'backfill' pour rattraper le temps perdu, puis en temps réel.
    """
    # Initialisation du producteur Kafka
    producer = Producer({'bootstrap.servers': KAFKA_BROKER})

    # État initial du système
    current_humidity = 60.0  # Pourcentage d'humidité de départ
    irrigation_on = False    # État de l'irrigation (False = arrêtée)
    
    # Détermine le point de départ temporel (soit dernière DB, soit J-60)
    current_time = get_latest_timestamp()
    
    print("=" * 60)
    print("Starting Data Generation for Soil Moisture (BACKFILL + REALTIME MODE)")
    print("=" * 60)
    
    message_count = 0
    
    # Boucle infinie de simulation
    while True:
        # -------------------------------------------------------------------------
        # Logique de transition d'état de l'irrigation
        # -------------------------------------------------------------------------
        # Si l'humidité tombe sous 30%, on déclenche l'arrosage
        if current_humidity < 30.0 and not irrigation_on:
            irrigation_on = True
        # Si l'humidité dépasse 80%, on arrête l'arrosage
        elif current_humidity > 80.0 and irrigation_on:
            irrigation_on = False

        # -------------------------------------------------------------------------
        # Simulation de la physique (variation de l'humidité et du temps)
        # -------------------------------------------------------------------------
        if irrigation_on:
            # Si irrigation active : on avance de 1 minute et l'humidité augmente
            time_step = timedelta(minutes=1)
            humidity_change = random.uniform(1.0, 3.0)
            current_humidity += humidity_change
        else:
            # Si irrigation arrêtée : on avance de 1 heure et l'humidité diminue (évaporation)
            time_step = timedelta(hours=1)
            humidity_change = random.uniform(0.5, 2.0)
            current_humidity -= humidity_change

        # Bornage de l'humidité entre 0% et 100% (limites physiques)
        current_humidity = max(0.0, min(100.0, current_humidity))
        current_time += time_step
        
        # -------------------------------------------------------------------------
        # Simulation d'anomalies capteur (Qualité des données)
        # -------------------------------------------------------------------------
        reported_humidity = current_humidity
        # 1.5% de chance d'injecter une valeur aberrante pour simuler un capteur défaillant
        if random.random() < 0.015:
            reported_humidity = random.choice([-25.0, 145.0, 200.0, -10.0])

        now = datetime.now()

        # -------------------------------------------------------------------------
        # Gestion du mode temps réel vs backfill
        # -------------------------------------------------------------------------
        # Si l'heure générée est dans le futur, c'est qu'on a rattrapé le présent.
        # On attend alors en temps réel avant de générer le prochain point.
        if current_time > now:
            wait_seconds = (current_time - now).total_seconds()
            status_str = "ON  (waiting 1 min)" if irrigation_on else "OFF (waiting 1 hour)"
            print(f"\n[REAL-TIME MODE] Caught up to present. {status_str}")
            print(f"Sleeping for {wait_seconds:.1f} seconds until {current_time.strftime('%Y-%m-%d %H:%M:%S')}...")
            time.sleep(wait_seconds)
            # Resynchronisation après l'attente
            now = datetime.now()

        # -------------------------------------------------------------------------
        # Création et envoi du message Kafka
        # -------------------------------------------------------------------------
        data = {
            'timestamp': current_time.isoformat(),
            'humidity': round(reported_humidity, 2),
            'irrigation_status': 1 if irrigation_on else 0,
            'source': 'simulation'
        }

        # Envoi asynchrone au topic Kafka avec une clé (état irrigation)
        producer.produce(TOPIC, key=str(irrigation_on), value=json.dumps(data), callback=delivery_report)
        
        # -------------------------------------------------------------------------
        # Log et poll (nettoyage de la file d'attente)
        # -------------------------------------------------------------------------
        # Pendant le backfill : log tous les 100 messages
        if message_count % 100 == 0:
            producer.poll(0)
            if current_time <= now:
                print(f"[BACKFILL] Generated up to {current_time.strftime('%Y-%m-%d %H:%M')} | Humidity: {current_humidity:5.1f}%")

        message_count += 1
        
        # En temps réel : log à chaque message
        if current_time >= now:
            producer.poll(0)
            print(f"[{message_count:04d}] Irrigation: {'ON ' if irrigation_on else 'OFF'} | "
                  f"Humidity: {current_humidity:5.1f}% | "
                  f"Time: {current_time.strftime('%Y-%m-%d %H:%M')}")

if __name__ == '__main__':
    # Pause au démarrage pour laisser le temps aux services Kafka et Postgres de se lancer
    print("Waiting 15s for Kafka and Postgres to initialize...")
    time.sleep(15)
    main()