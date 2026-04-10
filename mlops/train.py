#imports
import os
import psycopg2
import pandas as pd
import mlflow
import mlflow.sklearn
from sklearn.model_selection import train_test_split
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_squared_error, mean_absolute_error, r2_score

# Database configurations
DB_HOST = os.getenv('DB_HOST', 'postgres')
DB_USER = os.getenv('DB_USER', 'airflow')
DB_PASSWORD = os.getenv('DB_PASSWORD', 'airflow')
DB_NAME = os.getenv('DB_NAME', 'airflow')

# MLflow configurations
MLFLOW_TRACKING_URI = os.getenv('MLFLOW_TRACKING_URI', 'http://mlflow:5000')

def get_data():
    conn = psycopg2.connect(
        host=DB_HOST,
        user=DB_USER,
        password=DB_PASSWORD,
        dbname=DB_NAME
    )
    query = "SELECT * FROM raw_soil_moisture ORDER BY timestamp ASC;"
    df = pd.read_sql_query(query, conn)
    conn.close()
    return df

def feature_engineering(df):
    if df.empty:
        return df
    
    # We will try to predict the humidity 1 step (1 unit of time) into the future
    # Features: current humidity, irrigation_status
    df['target_humidity'] = df['humidity'].shift(-1)
    df.dropna(inplace=True)
    return df

def train_model():
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    mlflow.set_experiment("Soil_Moisture_Prediction")

    with mlflow.start_run():
        print("Fetching data from database...")
        df = get_data()
        
        if len(df) < 50:
            print("Not enough data to train. Skipping...")
            return

        print(f"Data shape: {df.shape}")
        df = feature_engineering(df)
        
        X = df[['humidity', 'irrigation_status']]
        y = df['target_humidity']
        
        X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)
        
        print("Training model...")
        model = LinearRegression()
        model.fit(X_train, y_train)
        
        predictions = model.predict(X_test)
        
        rmse = mean_squared_error(y_test, predictions, squared=False)
        mae = mean_absolute_error(y_test, predictions)
        r2 = r2_score(y_test, predictions)
        
        print(f"RMSE: {rmse}, MAE: {mae}, R2: {r2}")
        
        # Log metrics
        mlflow.log_metric("rmse", rmse)
        mlflow.log_metric("mae", mae)
        mlflow.log_metric("r2", r2)
        
        # Log model
        mlflow.sklearn.log_model(model, "model")
        
        print("Model training completed and logged to MLflow.")

if __name__ == "__main__":
    train_model()
