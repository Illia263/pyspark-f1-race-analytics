# 🏎️ F1 Telemetry Data Pipeline & AI Analyst

An end-to-end Data Engineering and AI Analytics platform for Formula 1 race telemetry. This project ingests raw Formula 1 race and telemetry data, processes it through a **Medallion Architecture (Bronze → Silver → Gold)** using **Apache Spark** and **Google Cloud Storage**, stores analytical aggregates in **PostgreSQL**, and provides a multilingual **AI SQL Analyst** powered by **Google Gemini**, **LangChain**, and **Streamlit**.

---

## 🎯 Project Purpose

Formula 1 telemetry generates massive amounts of high-frequency sensor data (speed, RPM, gear, throttle, brake, GPS coordinates) for every driver on every lap. Raw telemetry is difficult to query directly for strategic insights like tyre degradation.

This project solves that problem by:
1. **Automating data ingestion and transformation** for any F1 Grand Prix (seasons 2018–2026) via an orchestrated, idempotent pipeline.
2. **Computing tyre performance and degradation metrics** (speed drop across tyre life in high-speed/high-gear segments).
3. **Democratizing data access** through a conversational AI agent that translates natural language questions (in English, Ukrainian, or other languages) into PostgreSQL queries and returns clear analytical answers.

---

## 🏗️ System Architecture

The platform follows a modern data lakehouse + AI agent architecture:

```text
FastF1 API ──► [Airflow: Fetch] ──► GCS (Bronze / Raw Parquet)
                                         │
                                         ▼
                               [Airflow: Spark Silver]
                               (Broadcast Join & Lap Distance)
                                         │
                                         ▼
                               GCS (Silver Parquet)
                                         │
                                         ▼
                               [Airflow: Spark Gold]
                               (Tyre Degradation & Speed Drop)
                                         │
                         ┌───────────────┴───────────────┐
                         ▼                               ▼
               GCS (Gold Parquet)               PostgreSQL Database
                                            (race_and_tyre_performance)
                                                         │
                                                         ▼
                                            LangChain SQL Agent + Gemini
                                                         │
                                                         ▼
                                               Streamlit Web UI
```

### Pipeline Stages (`f1_data_analytics` DAG)
1. **Validation (`validate_data`)**: Verifies that the requested `year` and `track` exist in FastF1 before starting the pipeline.
2. **Bronze Layer (`fetching`)**: Downloads race lap data and per-driver telemetry using `FastF1`, enriches it with race winner and fastest-lap driver metadata, and writes partitioned Parquet files (`year`, `track`) to Google Cloud Storage.
3. **Silver Layer (`silver_script`)**: Reads raw laps and telemetry in PySpark, joins them using a **broadcast join** on driver number and session timestamps, and calculates time deltas, speed (m/s), segment distance, and cumulative lap distance using Spark Window functions.
4. **Idempotency (`clear_old_data`)**: Ensures the `race_and_tyre_performance` table exists in PostgreSQL and removes any previous records for the target `year` and `track` to prevent duplicates.
5. **Gold Layer (`gold_script`)**: Filters Silver telemetry for representative high-speed driving (`nGear` between 4 and 6, `Speed > 150 km/h`), aggregates average speed per driver, tyre compound, and tyre life, computes lap-over-lap `speed_drop` using `LAG()` window functions, saves Gold Parquet files to GCS, and writes the final results to PostgreSQL via JDBC.

---

## 🛠️ Tech Stack & Why Each Technology Is Used

### Data Engineering & Orchestration
* **Apache Airflow (`2.9.2`)**: Orchestrates the end-to-end ETL workflow (`f1_pipeline_dag.py`), manages parameterized DAG runs (`year`, `track`), handles retries with exponential backoff, and injects database credentials securely via `PostgresHook`.
* **Apache Spark (PySpark)**: Performs scalable distributed data transformations across the Silver and Gold layers, including broadcast joins, window functions (`lag`, running sums), and high-throughput Parquet/JDBC I/O.
* **FastF1**: Python library used to fetch official Formula 1 timing data, lap records, and high-frequency car telemetry.
* **Google Cloud Storage (GCS)**: Serves as the cloud Data Lake storing partitioned Bronze, Silver, and Gold Parquet datasets (connected via `gcsfs` and the Hadoop GCS Connector).
* **PostgreSQL (`15`)**: Serves as the relational serving layer (`race_and_tyre_performance` table) optimized for fast analytical SQL queries from the AI agent.

### AI Agent & Frontend
* **Google Gemini (`gemini-3.5-flash-lite`)**: Large Language Model powering natural language understanding, SQL query generation, and multilingual response synthesis.
* **LangChain (`langchain`, `langchain-community`, `langchain-google-genai`)**: Builds the tool-calling SQL Agent (`create_sql_agent`) that inspects the PostgreSQL schema, executes `SELECT` queries, and formulates answers in the user's exact language.
* **SQLAlchemy & `psycopg2`**: Manages the database connection between the LangChain SQL toolkit and PostgreSQL.
* **Streamlit**: Provides an interactive, chat-based web interface (`app.py`) with sidebar prompt suggestions, session state history, and API rate-limit handling.

### Infrastructure & DevOps
* **Docker & Docker Compose**: Containerizes and orchestrates the three core services (`postgres_db`, `airflow_spark` with OpenJDK 17 & GCS connector, and `ai-agent`), ensuring a reproducible environment.

---

## 🌐 Live Demo

Try the deployed AI Telemetry Analyst directly in your browser:

👉 **[https://f1-ai-analyst.streamlit.app/](https://f1-ai-analyst.streamlit.app/)**

---

## 💻 Local Setup & Full Deployment

If you want to run the entire application (including the Airflow + Spark data pipeline, PostgreSQL database, and Streamlit AI Agent) locally on your computer, please read **[deployment.md](./deployment.md)** for step-by-step instructions.