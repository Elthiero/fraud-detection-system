import pandas as pd
import logging

# =========================================================
# LOGGER SETUP
# =========================================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("logs/prepare_test_data.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# =========================================================
# LOAD ORIGINAL CSV
# =========================================================
input_path = "data/test_transaction.csv"
logger.info(f"Loading original dataset from {input_path}")

try:
    df_full = pd.read_csv(input_path)
    logger.info(f"Successfully loaded {df_full.shape[0]} rows, {df_full.shape[1]} columns")
except Exception as e:
    logger.error(f"Failed to load dataset: {e}")
    raise

# =========================================================
# SELECT REQUIRED COLUMNS
# =========================================================
required_cols = [
    "TransactionID",      # optional – helps track predictions
    "TransactionAmt",
    "TransactionDT",
    "ProductCD",
    "card4",
    "card6",
    "addr1",
    "dist1",
    "P_emaildomain"
]

# Keep only columns that exist in the dataset
available_cols = [col for col in required_cols if col in df_full.columns]
missing_from_source = set(required_cols) - set(available_cols)
if missing_from_source:
    logger.warning(f"These required columns are missing from the CSV: {missing_from_source}")

logger.info(f"Selected {len(available_cols)} columns: {available_cols}")
df_test = df_full[available_cols].copy()

# =========================================================
# CHECK FOR MISSING VALUES
# =========================================================
logger.info("Checking for missing values in selected columns...")
missing_counts = df_test.isnull().sum()
missing_cols = missing_counts[missing_counts > 0]

if not missing_cols.empty:
    logger.info(f"Missing values found:\n{missing_cols}")
    initial_rows = len(df_test)
    # Remove rows with any missing values in the selected columns
    df_test.dropna(inplace=True)
    rows_removed = initial_rows - len(df_test)
    logger.info(f"Removed {rows_removed} rows containing missing values. Remaining rows: {len(df_test)}")
else:
    logger.info("No missing values found in selected columns.")

# =========================================================
# SAMPLE A SUBSET
# =========================================================
# keep only first 10,000 rows (faster testing)
df_test = df_test.head(10000)
logger.info(f"Sampled first 10,000 rows. New shape: {df_test.shape}")

# =========================================================
# SAVE CLEAN CSV
# =========================================================
output_path = "data/data_for_api.csv"
try:
    df_test.to_csv(output_path, index=False)
    logger.info(f"Created clean test file: {output_path}")
    logger.info(f"Final shape: {df_test.shape[0]} rows, {df_test.shape[1]} columns")
    logger.info(f"Columns saved: {list(df_test.columns)}")
except Exception as e:
    logger.error(f"Failed to save CSV: {e}")
    raise

logger.info("Script completed successfully")