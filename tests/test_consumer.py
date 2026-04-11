import pytest
from unittest.mock import MagicMock, patch

# --- Simulation d'une fonction simplifiée du Membre 2 ---
# (Dans la réalité, vous importeriez sa fonction depuis data_ingestion.consumer)
def process_kafka_message_to_db(message_value, db_cursor):
    """Fonction factice simulant le traitement d'un message Kafka vers PostgreSQL"""
    if "humidity" not in message_value:
        raise ValueError("Donnée corrompue : humidité manquante")
    
    query = "INSERT INTO raw_soil_moisture (humidity, irrigation_status) VALUES (%s, %s)"
    db_cursor.execute(query, (message_value['humidity'], message_value['irrigation_status']))
    return True
# ---------------------------------------------------------

def test_ingestion_donnees_valides():
    """Test vérifiant que les données valides génèrent la bonne requête SQL"""
    
    # 1. On crée un faux message provenant de Kafka (simulant vos capteurs)
    mock_message = {
        "device_id": "esp32_zone_A",
        "humidity": 45.2,
        "temperature": 26.5,
        "irrigation_status": 0
    }
    
    # 2. On crée un faux curseur de base de données (Mock)
    mock_cursor = MagicMock()
    
    # 3. On exécute la fonction avec nos fausses données
    resultat = process_kafka_message_to_db(mock_message, mock_cursor)
    
    # 4. Assertions (Vérifications)
    assert resultat is True, "Le traitement devrait réussir"
    
    # On vérifie que la commande SQL INSERT a bien été appelée UNE fois
    assert mock_cursor.execute.call_count == 1, "Une requête SQL doit être exécutée"
    
    # On vérifie que les bonnes valeurs ont été passées à la requête SQL
    args_appel = mock_cursor.execute.call_args[0] # Récupère les arguments de l'appel
    assert args_appel[1] == (45.2, 0), "Les valeurs insérées ne correspondent pas au message Kafka"

def test_ingestion_donnees_corrompues():
    """Test vérifiant que le script rejette un message sans humidité"""
    
    mock_message_invalide = {"device_id": "esp32_zone_A", "temperature": 26.5} # Humidité manquante
    mock_cursor = MagicMock()
    
    # On vérifie que la fonction lève bien une erreur ValueError
    with pytest.raises(ValueError, match="humidité manquante"):
        process_kafka_message_to_db(mock_message_invalide, mock_cursor)