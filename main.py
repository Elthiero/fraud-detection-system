#!/usr/bin/env python3
"""
Orchestrator for Real-Time Fraud Detection System.
Starts FastAPI producer, Spark consumer, and Streamlit dashboard.
Logs all outputs to both console and a file.
"""

import os
import sys
import subprocess
import time
import signal
import logging
from datetime import datetime

# =========================================================
# LOGGER SETUP
# =========================================================
log_filename = f"logs/main_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
os.makedirs("logs", exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_filename),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

# =========================================================
# CONFIGURATION
# =========================================================
PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
VENV_PYTHON = os.path.join(PROJECT_ROOT, "venv", "bin", "python")
UVICORN_CMD = [VENV_PYTHON, "-m", "uvicorn", "api.producer:app", "--reload", "--port", "8000"]
STREAMLIT_CMD = [VENV_PYTHON, "-m", "streamlit", "run", "dashboard/app.py", "--server.port", "8501"]
SPARK_SUBMIT_CMD = [
    "spark-submit",
    "--jars", "postgresql-42.7.3.jar",
    "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1",
    "spark/consumer.py"
]

# =========================================================
# UTILITY FUNCTIONS
# =========================================================
def check_kafka():
    """Check if Kafka is reachable on localhost:9092."""
    import socket
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    result = sock.connect_ex(('localhost', 9092))
    sock.close()
    return result == 0

def check_postgres():
    """Check if PostgreSQL is reachable using psycopg2."""
    try:
        import psycopg2
        from configs.config import postgres_config
        conn = psycopg2.connect(postgres_config.connection_string)
        conn.close()
        return True
    except Exception as e:
        logger.error(f"PostgreSQL connection failed: {e}")
        return False

def start_process(cmd, name, log_file):
    """Start a subprocess, redirect output to log file, and return process object."""
    logger.info(f"Starting {name}...")
    try:
        with open(log_file, "w") as f:
            proc = subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT, text=True)
        logger.info(f"{name} started with PID {proc.pid}. Logging to {log_file}")
        return proc
    except Exception as e:
        logger.error(f"Failed to start {name}: {e}")
        return None

def stop_process(proc, name):
    """Terminate a subprocess gracefully."""
    if proc and proc.poll() is None:
        logger.info(f"Stopping {name} (PID {proc.pid})...")
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            logger.warning(f"{name} did not terminate, killing...")
            proc.kill()
            proc.wait()
        logger.info(f"{name} stopped.")

# =========================================================
# MAIN
# =========================================================
def main():
    logger.info("=" * 60)
    logger.info("Fraud Detection System Orchestrator Started")
    logger.info(f"Project root: {PROJECT_ROOT}")
    logger.info(f"Log file: {log_filename}")
    logger.info("=" * 60)

    # ===== Prerequisites =====
    if not check_kafka():
        logger.error("Kafka is not reachable at localhost:9092. Please start Kafka first.")
        sys.exit(1)
    logger.info("Kafka is reachable.")

    if not check_postgres():
        logger.error("PostgreSQL is not reachable. Please start PostgreSQL and check credentials.")
        sys.exit(1)
    logger.info("PostgreSQL is reachable.")

    # ===== Ensure required files exist =====
    required_files = [
        "api/producer.py",
        "dashboard/app.py",
        "spark/consumer.py",
        "models/fraud_model.pkl",
        "models/label_encoders.pkl",
        "data/data_for_api.csv"
    ]
    for f in required_files:
        if not os.path.exists(os.path.join(PROJECT_ROOT, f)):
            logger.error(f"Missing required file: {f}")
            sys.exit(1)
    logger.info("All required files present.")

    # ===== Start processes =====
    processes = {}
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    # FastAPI producer
    processes["producer"] = start_process(
        UVICORN_CMD,
        "FastAPI Producer",
        f"logs/producer_{timestamp}.log"
    )

    # Spark consumer (may take a few seconds to start)
    processes["spark"] = start_process(
        SPARK_SUBMIT_CMD,
        "Spark Consumer",
        f"logs/spark_{timestamp}.log"
    )

    # Streamlit dashboard
    processes["dashboard"] = start_process(
        STREAMLIT_CMD,
        "Streamlit Dashboard",
        f"logs/dashboard_{timestamp}.log"
    )

    # ===== Wait a bit for services to initialize =====
    logger.info("Waiting 5 seconds for services to initialize...")
    time.sleep(5)

    # ===== Monitor and handle shutdown =====
    def shutdown(signum, frame):
        logger.info("Received shutdown signal. Stopping all processes...")
        for name, proc in processes.items():
            stop_process(proc, name)
        logger.info("All processes stopped. Exiting.")
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    logger.info("All services started. Press Ctrl+C to stop.")
    while True:
        # Check if any process died unexpectedly
        for name, proc in processes.items():
            if proc and proc.poll() is not None:
                logger.error(f"{name} terminated unexpectedly (exit code {proc.returncode}). Shutting down.")
                shutdown(None, None)
        time.sleep(5)

if __name__ == "__main__":
    main()