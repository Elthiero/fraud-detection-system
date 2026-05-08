# Step‑by‑Step explanation of the entire project

## 📥 1. Data Collection

**Source:** IEEE‑CIS Fraud Detection dataset (Kaggle)  
**Files used:**

- `train_transaction.csv` → for model training  
- `test_transaction.csv` → for simulating live transactions  

The CSV files are placed in the `data/` folder.  
If the user does not want to download the full dataset, a pre‑trained model is included in `models/`.

---

## 🛠️ 2. Offline Model Training

**Script:** `notebooks/train_model_rf.py`

- Loads `train_transaction.csv`
- Selects 8 raw features: `TransactionAmt`, `TransactionDT`, `ProductCD`, `card4`, `card6`, `addr1`, `dist1`, `P_emaildomain`
- Engineers new features:
  - `log_amount` = log1p(amount)
  - `hour_of_day` = `TransactionDT` // 3600 % 24
  - `email_provider` = extract provider from `P_emaildomain`
- Fills missing values (numerical → `-999`, categorical → `"unknown"`)
- Label‑encodes categorical columns (`ProductCD`, `card4`, `card6`, `email_provider`) and saves the encoders
- Trains a **Random Forest classifier** with `class_weight="balanced"` (handles fraud/legit imbalance)
- Saves the model as `fraud_model.pkl` and encoders as `label_encoders.pkl`

---

## 🎬 3. Prepare Simulation Data

**Script:** `notebooks/data_for_api.py`

- Reads `test_transaction.csv`
- Keeps only the columns needed for the model (same as training)
- Drops rows with missing values
- Takes the first 10,000 rows (for fast simulation)
- Saves as `data/data_for_api.csv`

This cleaned CSV will be replayed as “live” transactions.

---

## 📡 4. Real‑Time Simulation (Producer)

**Component:** FastAPI (file: `api/producer.py`)

- Reads `data/data_for_api.csv` row by row
- For each row, serialises it as JSON and sends it to **Kafka topic `transactions`**
- Sends one transaction per second (configurable via `.env`)
- Provides a REST endpoint (`POST /transaction`) for manual injection

**Kafka** acts as the central event bus, decoupling the producer from the consumer.

---

## ⚡ 5. Stream Processing (Consumer)

**Component:** Spark Structured Streaming (`spark/consumer.py`)

- Reads from Kafka topic `transactions` as a **streaming DataFrame**
- Applies the **exact same feature engineering** as training (log amount, hour of day, email provider, missing value filling)
- Uses the saved `label_encoders.pkl` to convert categorical strings to integers (unseen categories → `-1`)
- Loads the trained `fraud_model.pkl`
- Calls `model.predict()` and `predict_proba()` on each micro‑batch
- Enriches each transaction with `prediction` (0/1) and `probability` (confidence)

The consumer runs continuously, processing new messages as they arrive.

---

## 💾 6. Dual Persistence (Lambda Architecture)

The enriched prediction DataFrame is written to **two places simultaneously**:

**a) PostgreSQL (speed layer)** → low‑latency, indexed queries for the dashboard  
**b) HDFS (batch layer)** → append‑only, columnar Parquet files for data lake / analytics

**PostgreSQL table:** `fraud_predictions`  
**HDFS directories:**

- `/data/raw/transactions` – raw Kafka messages (for auditing / retraining)
- `/data/predictions` – predictions with probabilities

This design follows the **lambda architecture**:

- **Speed layer** = PostgreSQL → real‑time dashboard  
- **Batch layer** = HDFS → historical analysis, model retraining

---

## 📊 7. Live Dashboard

**Component:** Streamlit (`dashboard/app.py`)

- Connects to PostgreSQL (credentials via `.env`)
- Refreshes every `N` seconds (configurable, default 5)
- Queries the latest predictions (all rows or recent time window)
- Displays:
  - **Real‑time metrics** (total transactions, fraud count, fraud rate)
  - **Fraud over time** – line chart (always visible, even with 0 fraud)
  - **Recent transactions** table (colour‑coded for fraud)
  - **High‑risk alerts** (confidence > 95%)

The dashboard updates automatically as new predictions are inserted by the Spark consumer.

---

## 🔁 8. Orchestration

**Script:** `main.py` (optional)

- Starts all services in separate subprocesses:
  - FastAPI producer
  - Spark consumer
  - Streamlit dashboard
- Verifies that Kafka and PostgreSQL are reachable before starting
- Logs all outputs into timestamped files inside `logs/`
- Gracefully shuts down everything on `Ctrl+C`

This gives a **one‑command launch**: `python main.py`

---

## 📁 9. Folder Structure & Configuration

- `.env` stores credentials (PostgreSQL, Kafka, paths)
- `configs/config.py` loads these variables and provides a clean interface
- Logs are written to `logs/` and never committed to Git
- All raw CSV files are ignored; only the prepared `data/data_for_api.csv` (small) can be kept

---

## 📌 Summary – End‑to‑End Flow

```text
Kaggle CSV → Training (scikit‑learn) → Model files
                 │
                 ▼
Test CSV → Clean & sample → `data_for_api.csv`
                 │
                 ▼
FastAPI Producer → Kafka → Spark Consumer → Feature engineering + Model inference
                                              │
                                              ├─► PostgreSQL (real‑time dashboard)
                                              └─► HDFS (data lake / batch analytics)
                                                              │
                                                              ▼
                                                    Streamlit Dashboard
```

Everything is **containerised via code** (no Docker required, but can be added). The system demonstrates **real‑time streaming, machine learning, transactional database, data lake, and interactive dashboards** – a complete modern data pipeline.
