# api/producer.py
import os
import time
import json
import logging
import threading
import pandas as pd
from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from fastapi import FastAPI, HTTPException

# Load environment variables
load_dotenv()

# =========================================================
# LOGGER SETUP
# =========================================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("logs/producer.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("producer")

# =========================================================
# CONFIGURATION
# =========================================================
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
TRANSACTIONS_PER_SECOND = float(os.getenv("TRANSACTIONS_PER_SECOND", "1"))
DATA_FILE = os.getenv("DATA_FILE", "data/data_for_api.csv")

# =========================================================
# KAFKA PRODUCER SETUP
# =========================================================
try:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode(),
        retries=5,
        acks='all'
    )
    logger.info(f"Kafka producer connected to {KAFKA_BOOTSTRAP_SERVERS}")
except NoBrokersAvailable:
    logger.error(f"No Kafka brokers available at {KAFKA_BOOTSTRAP_SERVERS}")
    raise
except Exception as e:
    logger.error(f"Failed to create Kafka producer: {e}")
    raise

# =========================================================
# LOAD DATA
# =========================================================
try:
    df = pd.read_csv(DATA_FILE)
    if 'TransactionID' not in df.columns:
        df['TransactionID'] = range(len(df))
    logger.info(f"Loaded {len(df)} transactions from {DATA_FILE}")
except FileNotFoundError:
    logger.error(f"Data file not found: {DATA_FILE}")
    raise
except Exception as e:
    logger.error(f"Error loading data: {e}")
    raise

# =========================================================
# FASTAPI APP
# =========================================================
app = FastAPI(title="Fraud Detection Producer")

@app.post("/transaction")
async def send_transaction(transaction: dict):
    """Manually send a transaction to Kafka."""
    try:
        future = producer.send(KAFKA_TOPIC, value=transaction)
        # Wait for acknowledgment (optional, but good for debugging)
        future.get(timeout=2)
        logger.debug(f"Sent manually: {transaction.get('TransactionID')}")
        return {"status": "sent", "transaction_id": transaction.get("TransactionID")}
    except Exception as e:
        logger.error(f"Failed to send transaction: {e}")
        raise HTTPException(status_code=500, detail=str(e))

# =========================================================
# SIMULATOR THREAD
# =========================================================
def simulate():
    """Continuously send transactions from the CSV to Kafka."""
    interval = 1.0 / TRANSACTIONS_PER_SECOND
    for _, row in df.iterrows():
        transaction = row.to_dict()
        try:
            producer.send(KAFKA_TOPIC, value=transaction)
            logger.info(f"Sent: TransactionID={transaction.get('TransactionID')}")
        except Exception as e:
            logger.error(f"Failed to send TransactionID={transaction.get('TransactionID')}: {e}")
        time.sleep(interval)

# Start the simulation thread (non-daemon so it keeps running)
simulator_thread = threading.Thread(target=simulate, daemon=False)
simulator_thread.start()

# =========================================================
# SHUTDOWN HANDLER (for graceful exit)
# =========================================================
import atexit
def shutdown():
    logger.info("Shutting down producer...")
    producer.flush()
    producer.close()
atexit.register(shutdown)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)