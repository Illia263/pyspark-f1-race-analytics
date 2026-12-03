# 🚀 Deployment Guide (Clean Machine Setup)

This guide walks you through running the **Formula 1 Telemetry Pipeline & AI SQL Analyst** from scratch on a clean machine using **Docker** and **Docker Compose**.

---

## 📋 Prerequisites

Before you start, make sure you have the following installed and ready:

1. **Docker & Docker Compose** ([Install Docker Desktop](https://www.docker.com/products/docker-desktop/))
2. **Git** (to clone the repository)
3. **Google Cloud Storage (GCS) Bucket & Service Account Key:**
   * A GCS bucket to store the `raw/`, `silver/`, and `gold/` Parquet layers.
   * A GCP Service Account JSON key file with **Storage Object Admin** permissions for that bucket.
4. **Groq API Key:**
   * Create a free API key at [console.groq.com](https://console.groq.com/).
5. **Recommended Hardware:**
   * At least **8–12 GB of RAM** allocated to Docker (PySpark is configured with `--driver-memory 8g` for Silver telemetry processing).

---

## 1️⃣ Clone the Repository

```bash
git clone https://github.com/Illia263/pyspark-f1-race-analytics.git
cd pyspark-f1-race-analytics
```

---

## 2️⃣ Add Your Google Cloud Service Account Key

1. Place your GCP Service Account JSON key file in the root of the project directory (for example, `gcs-key.json`).
2. Open `docker-compose.yaml` and update the volume mount under `airflow_spark` to match your key filename:

```yaml
volumes:
  - ./gcs-key.json:/opt/airflow/gcs-key.json:ro
```

> ⚠️ **Security Note:** Never commit your `.json` key file or `.env` file to Git. Make sure both are listed in `.gitignore`.

---

## 3️⃣ Configure Environment Variables

Create a `.env` file in the root directory of the project and fill in your credentials:

```env
# PostgreSQL Configuration
POSTGRES_USER=f1_user
POSTGRES_PASSWORD=your_strong_password
POSTGRES_DB=f1_telemetry
DB_PORT=5432

# Airflow Connection String (points to the postgres_db container)
AIRFLOW_CONN_POSTGRES_CONN_ID=postgresql://f1_user:your_strong_password@postgres_db:5432/f1_telemetry

# Google Cloud Storage
GCS_BUCKET_NAME=your-gcs-bucket-name

# AI Agent (Groq API)
GROQ_API_KEY=your_groq_api_key_here

# Optional: Only needed if connecting the AI agent to an external/cloud PostgreSQL database
# DATABASE_URL=postgresql://user:password@host:5432/dbname
```

> 💡 **Note on `docker-compose.yaml`:** Under the `ai-agent` service, ensure `GROQ_API_KEY=${GROQ_API_KEY}` is passed in the `environment:` section so LangChain can authenticate with Groq.

---

## 4️⃣ Build & Start the Services

Start PostgreSQL, Apache Airflow + PySpark, and the Streamlit AI Agent with a single command:

```bash
docker compose up --build -d
```

Wait 1–2 minutes for Airflow to initialize its metadata database and start the web server. You can monitor the startup logs with:

```bash
docker compose logs -f airflow_spark
```

Once running, the following services will be available locally:

| Service | URL |
| :--- | :--- |
| **Streamlit AI Analyst UI** | [http://localhost:8501](http://localhost:8501) |
| **Apache Airflow UI** | [http://localhost:8080](http://localhost:8080) |
| **PostgreSQL Database** | `localhost:5432` |

---

## 5️⃣ Load Race Data via Apache Airflow

1. Retrieve the auto-generated Airflow `admin` password from the container logs:
   ```bash
   docker compose logs airflow_spark | grep "Password for the user"
   ```
2. Open the Airflow UI at **[http://localhost:8080](http://localhost:8080)** and log in with username `admin` and the password from Step 1.
3. Find the **`f1_data_analytics`** DAG and toggle it **ON**.
4. Click the **Play button (▶) → Trigger DAG w/ config** and enter your desired race parameters:
   ```json
   {
     "year": 2022,
     "track": "Monza"
   }
   ```
5. Watch the pipeline execute all 5 stages:
   `validate_data` → `fetching` → `silver_script` → `clear_old_data` → `gold_script`

Once `gold_script` succeeds, the processed data is saved in GCS and loaded into PostgreSQL's `race_and_tyre_performance` table.

---

## 6️⃣ Query the Data with the AI Analyst

1. Open **[http://localhost:8501](http://localhost:8501)** in your browser.
2. Start asking questions in any language (e.g., *"What races are loaded?"* or *"Who had the highest average speed in Monza 2022?"*).

---

## 🛑 Stopping & Cleaning Up

To stop all containers while keeping your PostgreSQL data intact:

```bash
docker compose down
```

To stop all containers **and** delete the local PostgreSQL volume (full reset):

```bash
docker compose down -v
```
