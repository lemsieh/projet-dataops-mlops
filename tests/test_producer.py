import pytest
from unittest.mock import patch

def test_format_donnees_telemetrie():
    # Simulation (Mock) d'un payload généré par l'ESP32 avant l'envoi vers Kafka
    mock_payload = {
        "sensor_id": "esp32_node_01",
        "humidity": 38.5,
        "temperature": 24.2,
        "irrigation_status": 0
    }

    # Vérifications (Assertions)
    assert "humidity" in mock_payload
    assert isinstance(mock_payload["humidity"], float)
    assert 0 <= mock_payload["humidity"] <= 100
    assert mock_payload["irrigation_status"] in [0, 1]