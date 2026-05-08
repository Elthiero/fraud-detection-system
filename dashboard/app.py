import time
import logging
import pandas as pd
import streamlit as st
import psycopg2
from psycopg2 import OperationalError
from configs.config import postgres_config

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("logs/dashboard.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("dashboard")

# ------------------------------------------------------------
# Database connection (with retry)
# ------------------------------------------------------------
def get_db_connection(max_retries=3, delay=2):
    for attempt in range(max_retries):
        try:
            conn = psycopg2.connect(postgres_config.connection_string)
            logger.info("Connected to PostgreSQL.")
            return conn
        except OperationalError as e:
            logger.warning(f"Attempt {attempt+1}/{max_retries} failed: {e}")
            if attempt < max_retries - 1:
                time.sleep(delay)
            else:
                raise
    return None

@st.cache_resource
def init_connection():
    return get_db_connection()

# ------------------------------------------------------------
# Streamlit UI
# ------------------------------------------------------------
st.set_page_config(layout="wide", page_title="Fraud Detection Dashboard")
st.title("🚨 Real-Time Fraud Detection Dashboard")

# Refresh interval slider
refresh_interval = st.sidebar.slider("Refresh interval (seconds)", min_value=2, max_value=30, value=5)
st.sidebar.info(f"Dashboard automatically refreshes every {refresh_interval} seconds.")

# Initialize connection
try:
    conn = init_connection()
except Exception as e:
    st.error(f"❌ Cannot connect to database: {e}")
    st.stop()

# Placeholder for live content
placeholder = st.empty()

# ------------------------------------------------------------
# Main update loop – runs forever
# ------------------------------------------------------------
while True:
    try:
        # Fetch the latest predictions (no LIMIT – shows all, but you can add a time filter)
        query = """
            SELECT transaction_id, amount, prediction, probability, timestamp
            FROM fraud_predictions
            ORDER BY timestamp DESC
        """
        df = pd.read_sql(query, conn)

        with placeholder.container():
            if df.empty:
                st.info("⏳ Waiting for predictions to arrive...")
            else:
                df['timestamp'] = pd.to_datetime(df['timestamp'])

                # Metrics row
                col1, col2, col3 = st.columns(3)
                total = len(df)
                frauds = df['prediction'].sum()
                rate = frauds / total if total > 0 else 0
                col1.metric("Total Transactions", f"{total:,}")
                col2.metric("Fraud Count", f"{frauds:,}")
                col3.metric("Fraud Rate", f"{rate:.2%}")

                # Fraud over time (always shows a chart, even with zero frauds)
                st.subheader("📈 Fraud Over Time")
                # Create a timeline covering the whole data range (or last hour if too big)
                if len(df) > 0:
                    min_ts = df['timestamp'].min().floor('min')
                    max_ts = df['timestamp'].max().ceil('min')
                    full_range = pd.date_range(start=min_ts, end=max_ts, freq='min')
                    fraud_counts = df[df['prediction'] == 1].groupby(df['timestamp'].dt.floor('min')).size()
                    fraud_over_time = fraud_counts.reindex(full_range, fill_value=0).reset_index()
                    fraud_over_time.columns = ['timestamp', 'fraud_count']
                    st.line_chart(fraud_over_time.set_index('timestamp'))
                else:
                    st.caption("No transactions yet – waiting for data.")

                # Recent transactions table
                st.subheader("📋 Recent Transactions")
                display_df = df[['transaction_id', 'amount', 'prediction', 'probability', 'timestamp']].head(20)
                styled = display_df.style.format({
                    'amount': '${:,.2f}',
                    'probability': '{:.2%}'
                }).map(lambda x: 'background-color: #ffcccc' if x == 1 else '', subset=['prediction'])
                st.dataframe(styled)

                # High‑confidence alerts
                high_risk = df[df['probability'] > 0.95]
                if not high_risk.empty:
                    st.error(f"⚠️ **{len(high_risk)} high‑risk alert(s)** (confidence > 95%)")
                    st.dataframe(high_risk[['transaction_id', 'amount', 'probability']].style.format({
                        'amount': '${:,.2f}',
                        'probability': '{:.2%}'
                    }))

        # Wait before next iteration
        time.sleep(refresh_interval)

    except OperationalError as e:
        logger.error(f"Database connection lost: {e}. Reconnecting...")
        with placeholder.container():
            st.error("⚠️ Lost connection to the database. Reconnecting...")
        time.sleep(2)
        conn = get_db_connection()
        continue
    except Exception as e:
        logger.error(f"Dashboard error: {e}", exc_info=True)
        with placeholder.container():
            st.error(f"❌ An error occurred: {e}")
        time.sleep(refresh_interval)