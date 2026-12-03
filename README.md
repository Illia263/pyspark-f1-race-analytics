# 🏎️ Formula 1 Telemetry Pipeline & AI SQL Analyst

[![Live Demo](https://img.shields.io/badge/Live%20Demo-Streamlit-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)](https://f1-ai-analyst.streamlit.app/)
[![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![PySpark](https://img.shields.io/badge/PySpark-ETL-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.9-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)](https://www.postgresql.org/)

An end-to-end **Data Engineering & AI Analytics** project that ingests real Formula 1 race telemetry, processes it through a **Medallion Architecture** (Raw → Silver → Gold) on Google Cloud Storage using **PySpark** and **Apache Airflow**, loads aggregated tyre degradation metrics into **PostgreSQL**, and lets users query the data in **any language** through a **LangChain + Groq AI SQL Agent** deployed on Streamlit.

🔗 **Try the Live App:** [https://f1-ai-analyst.streamlit.app/](https://f1-ai-analyst.streamlit.app/)

> **Data Scope:** The live database is currently populated with race telemetry **only for the 2022 Formula 1 season**. *(The Airflow pipeline supports fetching any season from 2018 to 2026 on demand.)*

---

## 📡 What is F1 Telemetry?

In Formula 1, **telemetry** is the high-frequency stream of sensor data transmitted continuously from each car during a race. Every fraction of a second, the car records metrics such as:
* **Speed (km/h)**, **RPM**, and **Gear (`nGear`)**
* **Throttle** and **Brake** application
* **Track Position (`X`, `Y` coordinates)**
* **Session Timestamps**

By combining this raw telemetry with lap-level metadata (such as **Tyre Compound**—`SOFT`, `MEDIUM`, `HARD`, `INTERMEDIATE`, `WET`—and **Tyre Life** in laps), engineers can measure how fast a car is running at specific points on the track and quantify **tyre degradation** (how much speed a driver loses as their tyres wear out).

---

## 🏗️ How It Works (Architecture)

```text
FastF1 API
   │
   ▼  (1. Fetch & Validate via Airflow)
Google Cloud Storage — Raw Layer (Parquet: laps & telemetry)
   │
   ▼  (2. PySpark Broadcast Join & Window Functions)
Google Cloud Storage — Silver Layer (Parquet: enriched telemetry + distance)
   │
   ▼  (3. PySpark Aggregations & Lag Window Functions)
Google Cloud Storage — Gold Layer (Parquet) ──► PostgreSQL (`race_and_tyre_performance`)
                                                      │
                                                      ▼  (4. Text-to-SQL Tool Calling)
                                          LangChain + Groq AI Agent
                                                      │
                                                      ▼
                                                Streamlit UI
```

### 1. Orchestration & Ingestion (Apache Airflow + FastF1)
* The `f1_data_analytics` Airflow DAG accepts `year` and `track` parameters.
* **`validate_data`**: Verifies that the requested Grand Prix exists in FastF1; skips gracefully if invalid.
* **`fetching`**: Downloads race session lap data and per-driver telemetry via `fastf1`, identifies the race winner and fastest-lap driver, and writes partitioned Parquet files (`year`, `track`) to the **Raw** layer in Google Cloud Storage (GCS).

### 2. Silver Transformation (PySpark)
* Reads Raw `laps` and `telemetry` Parquet files from GCS.
* Performs a **broadcast join** linking every telemetry timestamp to its corresponding lap, driver, tyre compound, and tyre age.
* Uses **PySpark Window Functions (`lag`, `sum`)** to calculate time deltas between sensor readings, incremental distance traveled, and cumulative lap distance (`total_dist_so_far`).
* Writes the cleaned, enriched dataset to the **Silver** layer in GCS with dynamic partition overwrite.

### 3. Gold Aggregation & Warehouse Load (PySpark + PostgreSQL)
* Filters telemetry to representative racing pace (`nGear` between 4 and 6, `Speed > 150 km/h`) to exclude pit stops, slow corners, and safety-car noise.
* Aggregates average speed (`avg_speed`) per driver, tyre compound, and tyre life.
* Applies a `lag` window function over `TyreLife` to compute `previous_lap_speed` and `speed_drop` (lap-over-lap tyre degradation).
* **`clear_old_data`** ensures **idempotency** by deleting existing rows for the target `(year, track)` before **`gold_script`** writes the final metrics to both the **Gold** GCS layer and PostgreSQL via **JDBC**.

### 4. Multilingual AI SQL Analyst (LangChain + Groq + Streamlit)
* Users ask natural-language questions in **any language** through the Streamlit chat interface.
* A LangChain **tool-calling SQL Agent** powered by **Groq API** (`openai/gpt-oss-120b`) translates the question into an optimized PostgreSQL query against `race_and_tyre_performance` (via SQLAlchemy & `psycopg2`), executes it, and replies in the user's exact language.

---

## 🛠️ Tech Stack

| Category | Technologies |
| :--- | :--- |
| **Data Processing** | Python 3.11, PySpark, Pandas, FastF1, Parquet |
| **Orchestration** | Apache Airflow 2.9 (TaskFlow API, retries & exponential backoff) |
| **Storage & Database** | Google Cloud Storage (GCS), PostgreSQL 15, JDBC, SQLAlchemy, `psycopg2` |
| **AI & Frontend** | LangChain (SQL Agent, Tool Calling), Groq API, Streamlit |
| **Infrastructure** | Docker, Docker Compose |

---

## 💬 Example Questions to Ask the AI

* *"What races are currently loaded in the database?"*
* *"Show the top 5 fastest drivers in Monza 2022."*
* *"Who had the highest average speed at Austria in 2022?"*
* *"What was the average SOFT tyre degradation during the race in Monaco 2022?"*
* *"How did Verstappen's tyres degrade over his stint in Silverstone 2022?"*

---

## 🚀 Running Locally

If you want to run the project on a clean machine, feel free to follow the [deployment.md](deployment.md) file.