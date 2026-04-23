# ETL Pipeline - E-Commerce Sales Analysis

Pipeline ETL automatisé pour l'analyse des ventes e-commerce, orchestré avec Apache Airflow.

## Stack technique
- **Python** — logique ETL et transformation
- **Pandas** — manipulation et transformation des données
- **PostgreSQL** — stockage des données sources et analytiques
- **Apache Airflow** — orchestration et scheduling des workflows
- **Docker** — containerisation de l'environnement

## Architecture du pipeline

orders (PostgreSQL) → extract → transform (Pandas) → load → sales_analytics (PostgreSQL)

## Structure du projet
etl-ecommerce-pipeline/
├── airflow/
│   ├── dags/
│   │   └── etl_pipeline.py
│   └── docker-compose.yml
└── README.md

## DAG Airflow
Le pipeline tourne quotidiennement à minuit (0 0 * * *) avec 4 tâches :
1. create_tables — Création des tables et index PostgreSQL
2. extract — Extraction des données depuis orders
3. transform — Calcul des KPIs avec Pandas
4. load — Insertion dans sales_analytics

## Lancer le projet
```bash
cd airflow
docker compose up -d
```

## Résultats
Les KPIs calculés (total_revenue, total_orders) sont insérés dans la table sales_analytics, prête pour le reporting BI.
