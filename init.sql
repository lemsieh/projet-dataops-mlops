CREATE TABLE IF NOT EXISTS raw_soil_moisture (
    id SERIAL PRIMARY KEY,
    timestamp TIMESTAMP NOT NULL,
    humidity FLOAT NOT NULL,
    irrigation_status INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS analytical_soil_moisture (
    id SERIAL PRIMARY KEY,
    time_window TIMESTAMP NOT NULL,
    avg_humidity FLOAT NOT NULL,
    max_humidity FLOAT NOT NULL,
    min_humidity FLOAT NOT NULL,
    total_irrigation_minutes INTEGER NOT NULL,
    pump_starts INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS data_quality_logs (
    id SERIAL PRIMARY KEY,
    timestamp TIMESTAMP NOT NULL,
    humidity FLOAT NOT NULL,
    error_type VARCHAR(50) NOT NULL
);
