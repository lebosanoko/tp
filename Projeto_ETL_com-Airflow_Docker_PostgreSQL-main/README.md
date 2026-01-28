# Pipeline ETL Professional avec Airflow, Docker et PostgreSQL — Portefeuille d'ingénierie de données IBGE

Ce projet fait partie de mon portefeuille d'ingénierie de données et démontre la construction d'un pipeline ETL moderne utilisé comme meilleures pratiques du marché.

## Objet

Extraire les données publiques de l'API IBGE, sauvegarder dans les fichiers JSON et transporter ces données dans un banc de données PostgreSQL 17, tout en étant géré par les DAG d'Apache Airflow dans un conteneur ambiant (Docker/Astronomer).

## Technologies utilisées

- **Apache Airflow** : Gestion des pipelines ETL
- **Docker & Docker Compose** : conteneurisation des services
- **PostgreSQL 17** : Banque de données relationnelle pour armazenamento dos dados
- **Python (pandas, sqlalchemy, requêtes)** : extraction, transformation et chargement des données
- **Astronome** : Ambiente de développement et d'exécution de Airflow

## Como Funciona

1. **Extraction** : les DAG d'Airflow extrament les données des points de terminaison publics de l'IBGE (états et groupes) et récupèrent les fichiers JSON.
2. **Transformation** : Les données sont traitées et normalisées avec les pandas.
3. **Carga** : Les données traitées sont chargées dans les tableaux PostgreSQL à l'aide de SQLAlchemy.
4. **Orquestration** : Tout le flux est automatisé et surveillé par Airflow.

## Côme Exécuteur

1. Sous le banc de données PostgreSQL isolé : 

```powershell 
docker compose -f postgres.yml up -d 
```

2. Démarrer l'astronome ambiant (Airflow) : 

```powershell 
démarrage du développement astro 
```

3. Créez une connexion `ibge_postgres` dans l'interface utilisateur Airflow, ouverte sur le banc externe (hôte : host.docker.internal, port : 5433, utilisateur : airflow, capteur : airflow, base de données : airflow).
4. Exécutez en tant que DAG `etl_ibge_estados` et `etl_ibge_agregados` sur l'interface d'Airflow.

## Structure du projet

- `dags/etl_ibge_dag.py` : code des DAG et fonctions ETL
- `include/raw_data/` : fichiers JSON extraits de l'API
- `postgres.yml` : Composer le fichier PostgreSQL externe
- `requirements.txt` : Dépendances Python

## Différences

- Pipeline 100% automatisé et reproductible
- Séparation entre les métadonnées du banc d'Airflow et le banc de données du projet
