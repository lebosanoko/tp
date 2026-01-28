Pipeline ETL Professional avec Airflow, Docker et PostgreSQL — Portefeuille d'ingénierie de données IBGE
Ce projet fait partie de mon portefeuille d'ingénierie de données et démontre la construction d'un pipeline ETL moderne utilisé comme meilleures pratiques du marché.

Objectif
Extraire les données publiques de l'API IBGE, sauvegarder les fichiers JSON et charger ces données dans un banc de données PostgreSQL 17, tout en étant géré par les DAG d'Apache Airflow dans un conteneur ambiant (Docker/Astronomer).

Technologies utilisées
Apache Airflow : Gestion des pipelines ETL
Docker & Docker Compose : Conteneurisation des services
PostgreSQL 17 : Banque de données relationnelle pour l'armement des données
Python (pandas, sqlalchemy, requêtes) : Extraction, transformation et chargement des données
Astronome : Ambiente de développement et execução do Airflow
Côme Funciona
Extraction : les DAG d'Airflow extraient les données des points de terminaison publics de l'IBGE (états et groupes) et récupèrent les fichiers JSON.
Transformation : Les données sont traitées et normalisées avec les pandas.
Charge : Les données traitées sont chargées dans les tableaux PostgreSQL en utilisant SQLAlchemy.
Orquestration : Tout le flux est automatisé et surveillé par Airflow.
Côme Exécuteur
Sous le banc de données PostgreSQL isolé :

docker compose -f postgres.yml up -d
Début de l'astronome ambiant (Airflow) :

démarrage du développement astro
Écrivez une connexion sans interface utilisateur Airflow, ouverte sur le banc externe (hôte : host.docker.internal, port : 5433, utilisateur : airflow, capteur : airflow, base de données : airflow).ibge_postgres

Exécutez comme les DAG et la police d'interface Airflow.etl_ibge_estadosetl_ibge_agregados

Structure du projet
dags/etl_ibge_dag.py : code des DAG et des fonctions ETL
include/raw_data/ : Fichiers JSON extraits de l'API
postgres.yml : Composer le fichier PostgreSQL externe
exigences.txt : Dépendances Python
Différentiels
Pipeline 100 % automatisé et reproductible
Séparation entre les métadonnées du banc d'Airflow et le banc de données du projet
