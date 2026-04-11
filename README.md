# 🌱 Projet Intégrateur DataMLOps — Irrigation Automatique

Pipeline complet de bout en bout pour le monitoring et la prédiction de l'humidité du sol, intégrant DataOps & MLOps.

## 🏗️ Architecture

```
Capteurs (simulés) → Kafka → PostgreSQL → Airflow (ETL) → MLflow (ML) → Grafana (Visualisation)
```

## 👥 Équipe & Rôles

| Membre | Rôle | Branche principale |
|--------|------|-------------------|
| LEMSIEH Mohammed | Chef de projet / DevOps | `main`, `develop` |
| OULHAJ Elhoussain | Data Engineer | `feature/data-pipeline` |
| GHARBY Jihad | ML Engineer | `feature/mlops` |
| OUMOUACHA Aziz | Data Analyst | `feature/visualization` |
| BENTALEB Abdelaziz | QA / Documentation | `feature/testing`, `feature/docs` |

## 🔀 Conventions Git

### Branches
- `main` — Production stable
- `develop` — Intégration (merge des features)
- `feature/<nom>` — Développement de nouvelles fonctionnalités
- `hotfix/<nom>` — Corrections urgentes

### Commits
Format : `<type>(<scope>): <description>`

Exemples :
```
feat(kafka): ajouter le producteur de données d'humidité
fix(consumer): corriger la connexion DB
docs(rapport): ajouter la section architecture
test(etl): ajouter tests d'agrégation
```

### Workflow
1. Créer une branche à partir de `develop`
2. Développer et commiter régulièrement
3. Pousser et créer une Pull Request
4. Code review par au moins 1 membre
5. Merge dans `develop` après approbation

## 🚀 Démarrage Rapide

```bash
# Cloner le projet
git clone <url-du-repo>
cd projet_collaboratif

# Lancer l'infrastructure
docker-compose up -d --build

# Vérifier les services
docker-compose ps
```

### Interfaces Web
| Service | URL | Identifiants |
|---------|-----|-------------|
| Airflow | http://localhost:8080 | admin / admin |
| Grafana | http://localhost:3000 | admin / admin |
| MLflow | http://localhost:5000 | — |

### 🗄️ Initialisation des Données Historiques (Backfill)
Afin d'obtenir un tableau de bord Grafana complet avec tout l'historique généré par le producteur simulé, exécutez la commande d'agrégation manuelle suivante. Celle-ci complète l'action par défaut du DAG Airflow qui se limite à l'heure courante :
```bash
docker compose exec -T postgres psql -U airflow -d airflow -c "INSERT INTO analytical_soil_moisture (time_window, avg_humidity, max_humidity, min_humidity, total_irrigation_minutes) SELECT date_trunc('hour', timestamp) AS time_window, AVG(humidity) AS avg_humidity, MAX(humidity) AS max_humidity, MIN(humidity) AS min_humidity, SUM(irrigation_status) AS total_irrigation_minutes FROM raw_soil_moisture GROUP BY date_trunc('hour', timestamp) ON CONFLICT DO NOTHING;"
```

## 📁 Structure du Projet

```
├── airflow/          # DAGs Airflow (ETL + MLOps)
├── data_generator/   # Producteur Kafka (simulation capteurs)
├── data_ingestion/   # Consommateur Kafka → PostgreSQL
├── mlops/            # Scripts d'entraînement ML
├── grafana/          # Provisioning Grafana
├── docs/             # Rapport LaTeX + Présentation Beamer
├── taches/           # Fichiers de tâches par membre
├── docker-compose.yml
└── init.sql          # Schéma de la base de données
```

