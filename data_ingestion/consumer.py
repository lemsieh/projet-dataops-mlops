import os
import json
import time
import psycopg2
from confluent_kafka import Consumer

# =============================================================================
# Configurations (Kafka et Base de Données)
# =============================================================================
# Récupération des variables d'environnement pour la connexion Kafka
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')
TOPIC = 'soil_moisture'

# Récupération des variables d'environnement pour la connexion PostgreSQL
DB_HOST = os.getenv('DB_HOST', 'localhost')
DB_USER = os.getenv('DB_USER', 'airflow')
DB_PASSWORD = os.getenv('DB_PASSWORD', 'airflow')
DB_NAME = os.getenv('DB_NAME', 'airflow')

def get_db_connection():
    """Établit et retourne une connexion à la base de données PostgreSQL."""
    return psycopg2.connect(
        host=DB_HOST,
        user=DB_USER,
        password=DB_PASSWORD,
        dbname=DB_NAME
    )

def main():
    # Configuration et initialisation du consommateur Kafka
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': 'soil_moisture_group',      # Identifiant du groupe de consommateurs
        'auto.offset.reset': 'earliest'         # Lit les messages depuis le début si pas de offset sauvegardé
    })
    
    # Abonnement au topic Kafka 'soil_moisture'
    consumer.subscribe([TOPIC])
    
    print("Starting Data Ingestion Consumer...")
    
    # -------------------------------------------------------------------------
    # Attente de la disponibilité de la base de données
    # -------------------------------------------------------------------------
    connected = False
    while not connected:
        try:
            conn = get_db_connection()
            cursor = conn.cursor()
            connected = True
        except psycopg2.OperationalError:
            # Si la BDD n'est pas prête, on attend 5 secondes avant de réessayer
            print("Database not ready yet, retrying in 5 seconds...")
            time.sleep(5)

    try:
        # Boucle principale de consommation des messages
        while True:
            # Interrogation du serveur Kafka (timeout de 1 seconde)
            msg = consumer.poll(1.0)
            
            if msg is None:
                continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue
            
            # Extraction et décodage des données JSON du message
            data = json.loads(msg.value().decode('utf-8'))
            print(f"Received: {data}")
            
            # ---------------------------------------------------------------------
            # Insertion des données dans la base de données
            # ---------------------------------------------------------------------
            try:
                cursor.execute(
                    "INSERT INTO raw_soil_moisture (timestamp, humidity, irrigation_status) VALUES (%s, %s, %s)",
                    (data['timestamp'], data['humidity'], data['irrigation_status'])
                )
                conn.commit()  # Validation de la transaction
            except Exception as e:
                # En cas d'erreur SQL, on affiche l'erreur et on annule la transaction
                print(f"Error inserting into DB: {e}")
                conn.rollback()

    except KeyboardInterrupt:
        # Gestion de l'arrêt manuel (Ctrl+C)
        pass
    finally:
        # Nettoyage des ressources : fermeture du consommateur et de la connexion BDD
        consumer.close()
        cursor.close()
        conn.close()

if __name__ == '__main__':
    # Délai initial pour laisser le temps aux services (Kafka/Postgres) de démarrer
    time.sleep(15)
    main()