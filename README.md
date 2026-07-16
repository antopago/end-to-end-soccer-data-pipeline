# End-to-End Soccer Data Pipeline & Analytics (OLTP ➔ OLAP)

An automated data engineering and machine learning pipeline designed to ingest, process, and analyze football data from the top 4 European leagues (England, Germany, Italy, Spain). This project implements a full ETL lifecycle, moving transactional operational data (`soccer_db`) into an analytical Data Warehouse (`soccer_dw`) using modern data technologies.

## Tech Stack & Tools
* **Database Layer:** MySQL (Operational OLTP `soccer_db` & Analytical OLAP `soccer_dw`)
* **Orchestration & ETL:** Apache Airflow
* **Data Processing & ML:** Python (Pandas, SQLAlchemy, PyMySQL, Scikit-Learn, XML parsing)
* **Visualization & BI:** Apache Superset

---

## System Architecture

```text
├── airflow_dags/
│   └── soccer_dw_scheduler.py       # Apache Airflow DAG defining tasks and execution flow
├── database_scripts/
│   ├── create_soccer_db.sql         # DDL script for OLTP database creation
│   └── create_soccer_dw.sql         # DDL script for OLAP Star Schema warehouse
├── jupyter_notebook/
│   └── import_to_mysql.ipynb        # Notebook for initial raw data ingestion into MySQL
└── superset/                        # SQL queries used to feed Apache Superset charts
    ├── chart_BuildUp_speed_of_5_teams_per_year.sql
    ├── chart_top_scorers_per_season.sql
    ├── chart_top_teams_by_corners_per_season.sql
    ├── chart_total_goals_per_league_per_season.sql
    └── chart_wonderkids_scout.sql
```

The project bridges the gap between transactional database models and analytical business intelligence through a multi-stage automated architecture:

```mermaid
graph TD
    A[European Soccer Raw Data] -->|Python / SQLAlchemy| B[(OLTP: soccer_db)]
    B -->|Apache Airflow ETL| C{Incremental Loader & XML Parser}
    C -->|Structured Data Load| D[(OLAP: soccer_dw - Star Schema)]
    D -->|K-Means Clustering| E[scouting_clusters_dw Table]
    D -->|BI Visualization| F[Apache Superset Dashboards]
    E --> F
```

---

## Database Modeling

### 1. Operational Schema (OLTP `soccer_db`)
Designed in 3rd Normal Form (3NF) to enforce transactional integrity, featuring structured tables for countries, leagues, teams, players, and matches.

### 2. Analytical Schema (OLAP `soccer_dw` - Star Schema)
Optimized for read-heavy analytical queries:
* **Fact Tables:** `matches_dw`, `goals_dw`, `corners_dw`.
* **Dimension Tables:** `players_dw`, `teams_dw`, `leagues_dw`, `countries_dw`.
* **Slowly Changing Dimensions (SCD Type 2):** Implemented on the player dimension using surrogate keys to track historical rating and physical attribute updates over different seasons.

---

## Airflow DAG Orchestration

The pipeline enforces database integrity by completing the operational ingestion before triggering the processing and machine learning tasks in parallel:

```python
# Task execution flow in soccer_dw_scheduler.py
run_etl_task >> [parse_task, parse_corners_task, run_kmeans_scouting]
```

### Task Mapping:
* **`run_incremental_etl`** (`run_etl_task`): Ingests transactional match records incrementally using date verification and SQL Transactions.
* **`parse_goals_xml`** (`parse_task`): Transforms semi-structured XML goal data into relational facts.
* **`parse_corners_xml`** (`parse_corners_task`): Flat-parses XML corner kick statistics.
* **`run_kmeans_scouting`** (`run_kmeans_scouting`): Standardizes technical attributes, clusters players (k=8) under 22, and automatically exports the Top 10 Wonderkids based on their efficiency ratio.

---

## Apache Superset Dashboards
The final analytical database feeds 5 interactive dashboards for tactical and scouting analysis:
* **Total Goals per League:** Compares scoring patterns across European leagues over seasons.
* **Top Scorers per Season:** Displays leading goal-scorers dynamically calculated from the XML parsing results.
* **Top Teams by Corners:** Analyzes corner frequencies to highlight set-piece execution strength.
* **Build-Up Play Speed:** Monitors tactical evolution trends of elite teams.
* **Wonderkids Scout List:** Renders the automated output of the K-Means clustering pipeline, ranking the highest-potential under-22 prospects.