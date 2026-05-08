import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))


import logging
import numpy as np
import pandas as pd
import joblib
import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, FloatType, IntegerType, LongType

from configs.config import postgres_config

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Load model and encoders
model = joblib.load("models/fraud_model.pkl")
encoders = joblib.load("models/label_encoders.pkl")

# Check if the table exists and create if not
def ensure_table_exists():
    """Create the fraud_predictions table if it doesn't exist."""
    conn = psycopg2.connect(postgres_config.connection_string)
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS fraud_predictions (
            id SERIAL PRIMARY KEY,
            transaction_id BIGINT,
            prediction INTEGER,
            probability FLOAT,
            amount FLOAT,
            addr1 INTEGER,
            timestamp TIMESTAMP DEFAULT NOW()
        )
    """)
    conn.commit()
    cur.close()
    conn.close()
    logger.info("Checked/Created table 'fraud_predictions'.")
    
ensure_table_exists()

# Schema for incoming JSON
schema = StructType([
    StructField("TransactionID", LongType(), True),
    StructField("TransactionAmt", FloatType(), True),
    StructField("TransactionDT", LongType(), True),
    StructField("ProductCD", StringType(), True),
    StructField("card4", StringType(), True),
    StructField("card6", StringType(), True),
    StructField("addr1", IntegerType(), True),
    StructField("dist1", IntegerType(), True),
    StructField("P_emaildomain", StringType(), True),
])

def encode_column(series, col_name):
    le = encoders[col_name]
    return series.apply(lambda x: le.transform([x])[0] if x in le.classes_ else -1)

def preprocess_and_predict(pdf: pd.DataFrame) -> pd.DataFrame:
    """Feature engineering + prediction"""
    pdf['log_amount'] = np.log1p(pdf['TransactionAmt'])
    pdf['hour_of_day'] = (pdf['TransactionDT'] // 3600) % 24
    pdf['P_emaildomain'] = pdf['P_emaildomain'].fillna('unknown')
    pdf['email_provider'] = pdf['P_emaildomain'].str.split('.').str[0].fillna('unknown')

    pdf['addr1'] = pdf['addr1'].fillna(-999)
    pdf['dist1'] = pdf['dist1'].fillna(-999)

    # Encode categoricals and **overwrite original columns** with encoded values
    pdf['ProductCD'] = encode_column(pdf['ProductCD'], 'ProductCD')
    pdf['card4'] = encode_column(pdf['card4'], 'card4')
    pdf['card6'] = encode_column(pdf['card6'], 'card6')
    pdf['email_provider'] = encode_column(pdf['email_provider'], 'email_provider')

    # Use the exact column names the model expects (same as training)
    feature_cols = ['ProductCD', 'card4', 'card6', 'addr1', 'dist1',
                    'log_amount', 'hour_of_day', 'email_provider']
    X = pdf[feature_cols].values

    pdf['prediction'] = model.predict(X)
    pdf['probability'] = model.predict_proba(X)[:, 1]

    return pdf[['TransactionID', 'prediction', 'probability', 'TransactionAmt', 'addr1']]

def write_to_postgres(df, epoch_id):
    if df.rdd.isEmpty():
        logger.info(f"Batch {epoch_id}: empty, skipping.")
        return

    # 1. Write raw transactions to HDFS (Parquet format)
    raw_output_path = "hdfs://localhost:9000/data/raw/transactions/"
    df.write \
        .mode("append") \
        .parquet(raw_output_path)
    logger.info(f"Batch {epoch_id}: {df.count()} raw events appended to HDFS.")

    # 2. Preprocess and predict (your existing logic)
    pdf = df.toPandas()
    results = preprocess_and_predict(pdf)
    spark_results = spark.createDataFrame(results)

    # 3. Write predictions to HDFS (Parquet format)
    pred_output_path = "hdfs://localhost:9000/data/predictions/"
    spark_results.write \
        .mode("append") \
        .parquet(pred_output_path)
    logger.info(f"Batch {epoch_id}: {len(results)} predictions appended to HDFS.")
    
    # 4. Write to PostgreSQL 
    conn = psycopg2.connect(postgres_config.connection_string)
    cur = conn.cursor()
    for _, row in results.iterrows():
        # Convert numpy types to Python scalars
        transaction_id = int(row.TransactionID) if hasattr(row.TransactionID, 'item') else row.TransactionID
        prediction = int(row.prediction) if hasattr(row.prediction, 'item') else row.prediction
        probability = float(row.probability) if hasattr(row.probability, 'item') else row.probability
        amount = float(row.TransactionAmt) if hasattr(row.TransactionAmt, 'item') else row.TransactionAmt
        addr1 = int(row.addr1) if hasattr(row.addr1, 'item') else row.addr1

        cur.execute(
            """
            INSERT INTO fraud_predictions (transaction_id, prediction, probability, amount, addr1)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (transaction_id, prediction, probability, amount, addr1)
        )
    conn.commit()
    cur.close()
    conn.close()
    logger.info(f"Batch {epoch_id}: inserted {len(results)} records")

# Spark session
spark = SparkSession.builder \
    .appName("FraudDetection") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1") \
    .getOrCreate()

# Read from Kafka
df_stream = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "transactions") \
    .option("startingOffsets", "latest") \
    .load() \
    .select(from_json(col("value").cast("string"), schema).alias("data")) \
    .select("data.*")

query = df_stream.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("append") \
    .start()

query.awaitTermination()