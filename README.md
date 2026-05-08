# Real-Time Fraud Detection System

[![Python](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Spark-4.1.1-orange.svg)](https://spark.apache.org/)
[![Kafka](https://img.shields.io/badge/Kafka-4.2.0-black.svg)](https://kafka.apache.org/)
[![Hadoop HDFS](https://img.shields.io/badge/Hadoop-3.5.0-yellow.svg)](https://hadoop.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-18-blue.svg)](https://www.postgresql.org/)
[![Streamlit](https://img.shields.io/badge/Streamlit-1.36-red.svg)](https://streamlit.io/)

## 🚀 Overview

An **end‑to‑end real‑time fraud detection pipeline** that simulates live transaction traffic, detects fraud using a Random Forest model, stores results in **PostgreSQL** (for low‑latency dashboards) and **HDFS** (as a data lake for batch analytics and model retraining).

**Tech stack:** Python, Apache Kafka, Apache Spark Structured Streaming, scikit‑learn, PostgreSQL, HDFS (Hadoop), Streamlit.

## 🧠 Key Features

- **Offline model training** – Random Forest with feature engineering (log amount, hour of day, email provider).
- **Real‑time data simulation** – FastAPI producer reads a CSV and sends transactions to Kafka at a configurable rate.
- **Stream processing** – Spark Structured Streaming reads from Kafka, applies the trained model, and writes predictions.
- **Dual persistence** – Predictions go to **PostgreSQL** (serving layer) and **HDFS** (data lake / batch layer).
- **Live dashboard** – Streamlit shows fraud rate, volume over time, recent transactions, and high‑risk alerts.
- **Modular & configurable** – Use `.env` for credentials and runtime settings.

## 🏗️ Architecture (Lambda)

```text
Offline training (scikit‑learn) → fraud_model.pkl + label_encoders.pkl
                │
                ▼
FastAPI producer ──► Kafka (topic: transactions) ──► Spark consumer
                                                              │
                                                              ├──► PostgreSQL (real‑time serving)
                                                              └──► HDFS (data lake / batch analytics)
                                                                     │
                                                                     ▼
                                                              (future: model retraining)
```

## 📦 Project Structure

```text
fraud-detection-system/
├── api/                     # FastAPI producer
├── configs/                 # Configuration loader (.env)
├── dashboard/               # Streamlit app
├── data/                    # CSV files (raw + prepared)
├── logs/                    # Application logs (gitignored)
├── models/                  # Trained model + encoders
├── notebooks/               # Training and data prep scripts
├── spark/                   # Spark streaming consumer
├── scripts/                 # Utility scripts
├── .env                     # Environment variables (gitignored)
├── .env.example             # Example environment file
├── .gitignore
├── main.py                  # Orchestrator (runs all services)
├── postgresql-42.7.3.jar    # JDBC driver
├── requirements.txt
└── README.md
```

## 📊 Data Source

This project uses the **IEEE-CIS Fraud Detection** dataset from Kaggle. The data must be downloaded and placed in the `data/` directory before training or running the pipeline.

**Required files:**

- `train_transaction.csv` → used for offline training (`train_model_rf.py`)
- `test_transaction.csv` → used for simulating live transactions (`data_for_api.py`)

**Download instructions:**

1. Visit the competition page: [IEEE-CIS Fraud Detection](https://www.kaggle.com/competitions/ieee-fraud-detection)
2. Accept the rules and download the dataset (you will need a Kaggle account).
3. Place the CSV files in the `data/` folder of the project.

**Alternative (using Kaggle API):**

```bash
kaggle competitions download -c ieee-fraud-detection
unzip ieee-fraud-detection.zip -d data/
```

Once the files are in place, the data preparation script (notebooks/data_for_api.py) will clean and sample the data automatically.

## 🛠️ Installation & Setup

### Prerequisites

- Python 3.12+
- Apache Kafka 4.2+ (KRaft mode) – [Download](https://kafka.apache.org/downloads)
- Apache Spark 4.1+ – (comes with `pyspark` package)
- PostgreSQL 18+ – [Download](https://www.postgresql.org/download/)
- Hadoop 3.5+ (for HDFS) – [Download](https://hadoop.apache.org/releases.html)
- Java 21+ – [Download](https://adoptium.net/)

### 1. Clone the repository

```bash
git clone https://github.com/Elthiero/fraud-detection-system.git
cd fraud-detection-system
```

### 2. Create a virtual environment

**Linux/macOS:**

```bash
python -m venv venv
source venv/bin/activate
```

**Windows:**

```bash
python -m venv venv
venv\Scripts\activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Download PostgreSQL JDBC driver

Spark needs the PostgreSQL JDBC jar to write to the database. Download it and place it in the project root:

**Linux/macOS:**

```bash
wget https://jdbc.postgresql.org/download/postgresql-42.7.3.jar
```

**Windows (PowerShell):**

```powershell
Invoke-WebRequest -Uri "https://jdbc.postgresql.org/download/postgresql-42.7.3.jar" -OutFile "postgresql-42.7.3.jar"
```

### 5. Configure environment variables

Copy the example environment file and edit it with your credentials:

**Linux/macOS:**

```bash
cp .env.example .env
```

**Windows:**

```bash
copy .env.example .env
```

Then open `.env` and fill in the values.

### 6. Set up PostgreSQL database

Run the following SQL commands to create the database, user, and table:

```bash
sudo -u postgres psql
```

Then execute:

```sql
-- Create database
CREATE DATABASE fraud_db;

-- Create user (replace 'fraud_password' with a strong password)
CREATE USER fraud_user WITH PASSWORD 'fraud_password';

-- Grant privileges on database
GRANT ALL PRIVILEGES ON DATABASE fraud_db TO fraud_user;

-- Connect to the new database
\c fraud_db

-- Create table for fraud predictions
CREATE TABLE IF NOT EXISTS fraud_predictions (
    id SERIAL PRIMARY KEY,
    transaction_id BIGINT,
    prediction INTEGER,
    probability FLOAT,
    amount FLOAT,
    addr1 INTEGER,
    timestamp TIMESTAMP DEFAULT NOW()
);

-- Grant privileges on table and sequence
GRANT ALL PRIVILEGES ON TABLE fraud_predictions TO fraud_user;
GRANT USAGE, SELECT ON SEQUENCE fraud_predictions_id_seq TO fraud_user;

-- Exit psql
\q
```

### 7. Start Kafka (KRaft mode – no ZooKeeper)

Kafka 4.2+ uses **KRaft** to manage metadata internally, eliminating the need for a separate ZooKeeper service.

**Linux/macOS:**

```bash
/opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/server.properties
```

**Windows:**

```bash
cd C:\kafka
bin\windows\kafka-server-start.bat config\server.properties
```

### 8. Start HDFS (Hadoop)

**Start the HDFS services:**

```bash
start-dfs.sh
```

**Create the required HDFS directories (data lake zones):**

```bash
hdfs dfs -mkdir -p /data/raw/transactions
hdfs dfs -mkdir -p /data/processed/features
hdfs dfs -mkdir -p /data/predictions
```

**Set the Hadoop configuration directory for Spark:**

```bash
export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop   # adjust if Hadoop is installed elsewhere
```

Add this to `~/.bashrc` to persist.

### 9. Prepare the data

```bash
python notebooks/data_for_api.py   # creates data/data_for_api.csv
```

### 10. Train the model

```bash
python notebooks/train_model_rf.py
```

### 11. Create the Kafka topic (if not auto‑created)

```bash
/opt/kafka/bin/kafka-topics.sh --create --topic transactions --bootstrap-server localhost:9092 --partitions 3
```

### 12. Run the full system

```bash
python main.py
```

This launches the producer, Spark consumer (which writes to **both** PostgreSQL and HDFS), and Streamlit dashboard.  
Access the dashboard at `http://localhost:8501`.

## 🧪 Testing the Pipeline

- Manually send a transaction via FastAPI:  
  `POST http://localhost:8000/transaction` with a JSON payload (use Postman or curl).
- Check predictions in PostgreSQL:  
  `SELECT * FROM fraud_predictions ORDER BY timestamp DESC LIMIT 10;`
- Check HDFS data:  
  `hdfs dfs -ls /data/predictions`
- View live metrics on the Streamlit dashboard.

## 📊 Dashboard Features

- **Real‑time metrics**: total transactions, fraud count, fraud rate.
- **Fraud over time**: line chart (always visible, even when zero).
- **Recent transactions**: table with color‑coded fraudulent rows.
- **High‑risk alerts**: transactions with confidence > 95%.

## 📂 Data Lake (HDFS) Structure

Once the pipeline runs, data is stored in HDFS as Parquet files:

```text
hdfs://localhost:9000/
├── data/
│   ├── raw/transactions/      # Raw Kafka messages (one file per batch)
│   └── predictions/           # Fraud predictions (enriched with model output)
```

You can analyze this data later with Spark SQL, Hive, or even for model retraining.

## 🧰 Requirements

See [`requirements.txt`](requirements.txt). Minimal core packages:

```text
fastapi
uvicorn
kafka-python
pyspark
psycopg2-binary
pandas
numpy
joblib
streamlit
scikit-learn
python-dotenv
```

## 🔧 .env.example

Create a file named `.env.example` in the project root:

```ini
# PostgreSQL
DB_HOST=localhost
DB_PORT=5432
DB_NAME=fraud_db
DB_USER=fraud_user
DB_PASSWORD=

# Kafka
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=transactions
TRANSACTIONS_PER_SECOND=1

# Data file
DATA_FILE=data/data_for_api.csv
```

## 🤝 Contributing

This project is part of my master's program – not open for external contributions, but feedback is welcome.

## 📝 License

This project is licensed under the MIT License – see the [LICENSE](LICENSE) file for details.

## 📬 Contact

Thierry Donambi – [GitHub](https://github.com/Elthiero) – [LinkedIn](https://linkedin.com/in/thierry-donambi/)

---

**Built with ❤️ for real‑time fraud prevention + robust data lake architecture.**
