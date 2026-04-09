import os
import json
import time
import random
import psycopg2
from datetime import datetime, timedelta, timezone
from confluent_kafka import Producer

# Kafka configuration
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')
TOPIC = 'soil_moisture'

# DB configuration (to get latest timestamp)
DB_HOST = os.getenv('DB_HOST', 'postgres')
DB_NAME = os.getenv('DB_NAME', 'airflow')
DB_USER = os.getenv('DB_USER', 'airflow')
DB_PASSWORD = os.getenv('DB_PASSWORD', 'airflow')

def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result. """
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        pass # print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

def get_latest_timestamp():
    """Connect to postgres to get the latest timestamp. If table doesn't exist or is empty, return 60 days ago."""
    print("Checking database for previous data...")
    retries = 5
    while retries > 0:
        try:
            conn = psycopg2.connect(
                host=DB_HOST,
                database=DB_NAME,
                user=DB_USER,
                password=DB_PASSWORD
            )
            cur = conn.cursor()
            
            # Check if table exists
            cur.execute("SELECT EXISTS (SELECT FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'raw_soil_moisture');")
            exists = cur.fetchone()[0]
            
            if exists:
                cur.execute("SELECT MAX(timestamp) FROM raw_soil_moisture;")
                res = cur.fetchone()
                if res and res[0] is not None:
                    latest = res[0]
                    # Ensure it is naive datetime for easy comparison if it comes back timezone-aware
                    if latest.tzinfo is not None:
                        latest = latest.replace(tzinfo=None)
                    conn.close()
                    print(f"Found existing data. Resuming from: {latest}")
                    return latest
            
            conn.close()
            print("No existing data found in database. Starting from 2 months ago.")
            return datetime.now() - timedelta(days=60)
            
        except psycopg2.OperationalError as e:
            print(f"Database not ready yet, retrying... ({e})")
            retries -= 1
            time.sleep(5)
        except Exception as e:
            print(f"Error fetching latest timestamp: {e}")
            break
            
    # Default to 60 days ago if all else fails
    print("Could not fetch from database. Starting from 2 months ago.")
    return datetime.now() - timedelta(days=60)

def main():
    producer = Producer({'bootstrap.servers': KAFKA_BROKER})

    current_humidity = 60.0  # initial percentage
    irrigation_on = False
    
    # Determine the starting time
    current_time = get_latest_timestamp()
    
    print("=" * 60)
    print("Starting Data Generation for Soil Moisture (BACKFILL + REALTIME MODE)")
    print("=" * 60)
    
    message_count = 0
    
    while True:
        # State transitions
        if current_humidity < 30.0 and not irrigation_on:
            irrigation_on = True
        elif current_humidity > 80.0 and irrigation_on:
            irrigation_on = False

        if irrigation_on:
            time_step = timedelta(minutes=1)
            humidity_change = random.uniform(1.0, 3.0)
            current_humidity += humidity_change
        else:
            time_step = timedelta(hours=1)
            humidity_change = random.uniform(0.5, 2.0)
            current_humidity -= humidity_change

        # Ensure humidity stays within physical bounds
        current_humidity = max(0.0, min(100.0, current_humidity))
        current_time += time_step
        
        # Simulate Data Quality Sensor Anomaly (1.5% chance)
        reported_humidity = current_humidity
        if random.random() < 0.015:
            # Inject impossible values to simulate a broken humidity sensor
            reported_humidity = random.choice([-25.0, 145.0, 200.0, -10.0])

        now = datetime.now()

        # If the generated time is in the future, we have caught up to "now".
        # We need to wait in real-time before generating the next point.
        if current_time > now:
            wait_seconds = (current_time - now).total_seconds()
            status_str = "ON  (waiting 1 min)" if irrigation_on else "OFF (waiting 1 hour)"
            print(f"\n[REAL-TIME MODE] Caught up to present. {status_str}")
            print(f"Sleeping for {wait_seconds:.1f} seconds until {current_time.strftime('%Y-%m-%d %H:%M:%S')}...")
            time.sleep(wait_seconds)
            # Re-sync 'now' after waiting
            now = datetime.now()

        # Generate payload
        data = {
            'timestamp': current_time.isoformat(),
            'humidity': round(reported_humidity, 2),
            'irrigation_status': 1 if irrigation_on else 0,
            'source': 'simulation'
        }

        producer.produce(TOPIC, key=str(irrigation_on), value=json.dumps(data), callback=delivery_report)
        
        # Periodically poll and log to show progress during backfill
        if message_count % 100 == 0:
            producer.poll(0)
            if current_time <= now:
                print(f"[BACKFILL] Generated up to {current_time.strftime('%Y-%m-%d %H:%M')} | Humidity: {current_humidity:5.1f}%")

        message_count += 1
        
        # If in real-time, poll and print every message
        if current_time >= now:
            producer.poll(0)
            print(f"[{message_count:04d}] Irrigation: {'ON ' if irrigation_on else 'OFF'} | "
                  f"Humidity: {current_humidity:5.1f}% | "
                  f"Time: {current_time.strftime('%Y-%m-%d %H:%M')}")

if __name__ == '__main__':
    print("Waiting 15s for Kafka and Postgres to initialize...")
    time.sleep(15)
    main()
