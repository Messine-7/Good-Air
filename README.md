# Good Air — pipeline de données qualité de l'air, météo et eau

Projet d'équipe (master data engineering). Pipeline data qui collecte toutes les 30 minutes la qualité de l'air et la météo de 20 grandes villes françaises, ainsi que la qualité de l'eau potable deux fois par mois, les charge dans **Snowflake** et les transforme avec **dbt**. L'orchestration est assurée par **Airflow**, chaque tâche tourne dans son propre conteneur Docker, et **Prometheus + Grafana** surveillent l'ensemble.

```mermaid
flowchart LR
  OW["OpenWeather API"] --> E1["elt/open_weather_extract.py"]
  AQ["AQICN API"] --> E2["elt/aqicn_extract.py"]
  HB["Hub'Eau<br/>(scraping Selenium)"] --> E3["etl/scrap_load_hubeau.py"]
  E1 & E2 -- "JSON brut" --> RAW[("Snowflake<br/>GOOD_AIR.RAW")]
  E3 -- "nettoyé" --> TR
  RAW -- "dbt run" --> TR[("Snowflake<br/>GOOD_AIR.TRANSFORMED")]
  subgraph Orchestration
    AF["Airflow<br/>DockerOperator"]
  end
  AF -.-> E1 & E2 & E3
  E1 -- métriques --> PG["Pushgateway"] --> PR["Prometheus"] --> GF["Grafana"]
```

## Ce que fait le pipeline

| DAG | Fréquence | Étapes |
|---|---|---|
| `pipeline_elt_docker` | toutes les 30 min | extraction OpenWeather et AQICN → chargement du JSON brut dans `RAW` → `dbt run` |
| `pipeline_etl_docker` | le 1er et le 15 du mois | scraping des résultats Hub'Eau (qualité de l'eau) → nettoyage en Python → chargement dans `TRANSFORMED` |

Deux approches cohabitent volontairement :

- **ELT** pour l'air et la météo : on charge le JSON tel quel, puis dbt le met à plat dans Snowflake (`LATERAL FLATTEN`, typage, conversion de fuseau horaire, dédoublonnage par station et par mesure) ;
- **ETL** pour l'eau : les données arrivent en fichiers à télécharger, elles sont nettoyées en Python avant chargement, de façon incrémentale à partir de la dernière date connue.

## Stack

| Brique | Outil |
|---|---|
| Orchestration | Apache Airflow 2.9 (`DockerOperator`, LocalExecutor) |
| Entrepôt | Snowflake (schémas `RAW` et `TRANSFORMED`) |
| Transformation | dbt (adaptateur Snowflake) |
| Extraction | Python, requests, Selenium |
| Monitoring | Prometheus, Pushgateway, Grafana, exporteur Airflow |
| Exécution | Docker Compose |

## Arborescence

```
dags/        DAGs Airflow
elt/         extraction OpenWeather et AQICN (image elt)
etl/         scraping et chargement Hub'Eau (image etl)
dbt/         projet dbt et profil Snowflake (lu depuis les variables d'environnement)
monitoring/  configuration Prometheus
```

## Lancer le projet

Prérequis : Docker, un compte Snowflake avec une base `GOOD_AIR` (schémas `RAW` et `TRANSFORMED`), des clés OpenWeather et AQICN.

```bash
cp .env.example .env          # puis remplir les clés et identifiants
docker compose build elt etl
docker compose up -d
```

- Airflow : http://localhost:8080
- Grafana : http://localhost:3000
- Prometheus : http://localhost:9090

Les secrets ne sont jamais commités : tout passe par `.env` (ignoré par git), y compris le profil dbt.

## Pistes d'amélioration

- tests dbt (`not_null`, `unique`, fraîcheur des sources) et modèles incrémentaux ;
- un rôle Snowflake dédié au pipeline, aux droits limités ;
- un tableau de bord Grafana versionné dans le dépôt.
