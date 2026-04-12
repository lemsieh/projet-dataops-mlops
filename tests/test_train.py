import pytest
import pandas as pd
import numpy as np
from sklearn.linear_model import LinearRegression

# IMPORTANT : À décommenter et adapter selon le nom exact de la fonction du Membre 3
# from mlops.train import train_model

@pytest.fixture
def donnees_capteurs_simulees():
    """
    Génère un dataset synthétique de 60 lignes pour simuler les remontées 
    des nœuds de capteurs avant entraînement.
    """
    np.random.seed(42) # Pour avoir toujours les mêmes données aléatoires à chaque test
    
    df = pd.DataFrame({
        'temperature': np.random.uniform(15.0, 45.0, 60),
        'humidite_actuelle': np.random.uniform(10.0, 60.0, 60),
        'irrigation_status': np.random.choice([0, 1], 60)
    })
    
    # Création d'une cible logique pour la régression : 
    # l'humidité future dépend de l'actuelle avec un peu de bruit
    df['humidite_future'] = df['humidite_actuelle'] * 0.85 + np.random.normal(0, 2, 60)
    
    return df

def test_structure_donnees_entrainement(donnees_capteurs_simulees):
    """Vérifie que notre mock a bien la forme attendue par le modèle."""
    df = donnees_capteurs_simulees
    
    # Vérification de la contrainte du Membre 3 : le dataset doit avoir > 50 lignes
    assert len(df) > 50, "Le dataset doit contenir plus de 50 enregistrements"
    
    # Vérification de l'absence de valeurs nulles
    assert df.isnull().sum().sum() == 0, "Les données ne doivent pas contenir de NaN"

def test_entrainement_regression_lineaire(donnees_capteurs_simulees):
    """
    Vérifie que la fonction d'entraînement renvoie bien un modèle valide
    et qu'il est capable de faire une prédiction.
    """
    df = donnees_capteurs_simulees
    
    # Séparation basique X (features) et y (target)
    X = df[['temperature', 'humidite_actuelle', 'irrigation_status']]
    y = df['humidite_future']
    
    # --- SIMULATION DE L'APPEL A LA FONCTION DU MEMBRE 3 ---
    # Dans la vraie version, tu remplaceras ces deux lignes par : 
    # modele = train_model(X, y)
    modele = LinearRegression()
    modele.fit(X, y)
    # -------------------------------------------------------
    
    # 1. On vérifie qu'un modèle a bien été instancié
    assert modele is not None, "La fonction d'entraînement n'a retourné aucun modèle"
    
    # 2. On vérifie que le modèle a bien une méthode 'predict' (c'est bien un modèle ML)
    assert hasattr(modele, 'predict'), "L'objet retourné ne possède pas de méthode 'predict'"
    
    # 3. On teste une prédiction factice pour vérifier qu'elle ne plante pas
    prediction_test = modele.predict([[25.0, 30.0, 0]])
    
    # L'humidité prédite doit être un nombre flottant
    assert isinstance(prediction_test[0], float), "La prédiction doit être un nombre décimal"