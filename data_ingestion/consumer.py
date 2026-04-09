import os
import json
import time
import psycopg2
from confluent_kafka import Consumer

# Configurations
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')
TOPIC = 'soil_moisture'
DB_HOST = os.getenv('DB_HOST', 'localhost')
DB_USER = os.getenv('DB_USER', 'airflow')
DB_PASSWORD = os.getenv('DB_PASSWORD', 'airflow')
DB_NAME = os.getenv('DB_NAME', 'airflow')

def get_db_connection():
    return psycopg2.connect(
        host=DB_HOST,
        user=DB_USER,
        password=DB_PASSWORD,
        dbname=DB_NAME
    )

def main():
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': 'soil_moisture_group',
        'auto.offset.reset': 'earliest'
    })
    
    consumer.subscribe([TOPIC])
    
    print("Starting Data Ingestion Consumer...")
    
    # Wait for DB to be ready
    connected = False
    while not connected:
        try:
            conn = get_db_connection()
            cursor = conn.cursor()
            connected = True
        except psycopg2.OperationalError:
            print("Database not ready yet, retrying in 5 seconds...")
            time.sleep(5)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue
            
            # Parse message
            data = json.loads(msg.value().decode('utf-8'))
            print(f"Received: {data}")
            
            # Insert into database
            try:
                cursor.execute(
                    "INSERT INTO raw_soil_moisture (timestamp, humidity, irrigation_status) VALUES (%s, %s, %s)",
                    (data['timestamp'], data['humidity'], data['irrigation_status'])
                )
                conn.commit()
            except Exception as e:
                print(f"Error inserting into DB: {e}")
                conn.rollback()

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        cursor.close()
        conn.close()

if __name__ == '__main__':
    # Wait for Kafka to be ready
    time.sleep(15)
    main()
