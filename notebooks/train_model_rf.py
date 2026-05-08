import pandas as pd
import numpy as np
import joblib
import logging
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import LabelEncoder
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report, roc_auc_score

# =========================================================
# LOGGER SETUP
# =========================================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("logs/model_training.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# =========================================================
# LOAD DATA
# =========================================================
logger.info("Loading dataset from data/train_transaction.csv")
try:
    df = pd.read_csv("data/train_transaction.csv")
    logger.info(f"Dataset loaded with shape {df.shape}")
except Exception as e:
    logger.error(f"Failed to load dataset: {e}")
    raise

# =========================================================
# SELECT FEATURES AND TARGET
# =========================================================
features = [
    "TransactionAmt",
    "TransactionDT",
    "ProductCD",
    "card4",
    "card6",
    "addr1",
    "dist1",
    "P_emaildomain"
]
target = "isFraud"

logger.info(f"Selecting features: {features}")
logger.info(f"Target column: {target}")
df = df[features + [target]]
logger.info(f"Data shape after selection: {df.shape}")

# =========================================================
# FEATURE ENGINEERING
# =========================================================
logger.info("Starting feature engineering...")

# Log transform transaction amount
df["log_amount"] = np.log1p(df["TransactionAmt"])
logger.info("Added log_amount feature")

# Extract hour of day from TransactionDT
df["hour_of_day"] = (df["TransactionDT"] // 3600) % 24
logger.info("Added hour_of_day feature")

# Extract email provider
df["email_provider"] = (
    df["P_emaildomain"]
    .fillna("unknown")
    .str.split(".")
    .str[0]
)
logger.info("Added email_provider feature")

# DROP UNUSED COLUMNS
df.drop(columns=["TransactionAmt", "TransactionDT", "P_emaildomain"], inplace=True)
logger.info("Dropped raw TransactionAmt, TransactionDT, P_emaildomain columns")

# =========================================================
# HANDLE MISSING VALUES
# =========================================================
logger.info("Handling missing values...")

# Numerical columns
numerical_cols = ["addr1", "dist1", "log_amount", "hour_of_day"]
for col in numerical_cols:
    missing = df[col].isna().sum()
    df[col] = df[col].fillna(-999)
    logger.info(f"Filled {missing} missing values in {col} with -999")

# Categorical columns
categorical_cols = ["ProductCD", "card4", "card6", "email_provider"]
for col in categorical_cols:
    missing = df[col].isna().sum()
    df[col] = df[col].fillna("unknown")
    logger.info(f"Filled {missing} missing values in {col} with 'unknown'")

# =========================================================
# LABEL ENCODING
# =========================================================
logger.info("Applying label encoding to categorical columns...")
encoders = {}

for col in categorical_cols:
    le = LabelEncoder()
    df[col] = le.fit_transform(df[col].astype(str))
    encoders[col] = le
    logger.info(f"Encoded column {col} with {len(le.classes_)} unique categories")

# =========================================================
# TRAIN / TEST SPLIT
# =========================================================
logger.info("Splitting data into train and test sets (80/20, stratified)")
X = df.drop(columns=[target])
y = df[target]

X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, random_state=42, stratify=y
)
logger.info(f"Train shape: {X_train.shape}, Test shape: {X_test.shape}")
logger.info(f"Fraud rate in train: {y_train.mean():.4f}, test: {y_test.mean():.4f}")

# =========================================================
# TRAIN MODEL
# =========================================================
logger.info("Initializing RandomForestClassifier (n_estimators=100, max_depth=10, balanced class weight)")
model = RandomForestClassifier(
    n_estimators=100,
    max_depth=10,
    random_state=42,
    class_weight="balanced",
    n_jobs=-1
)

logger.info("Starting model training...")
model.fit(X_train, y_train)
logger.info("Model training completed")

# =========================================================
# EVALUATION
# =========================================================
logger.info("Evaluating model on test set...")
y_pred = model.predict(X_test)
y_prob = model.predict_proba(X_test)[:, 1]

# Log classification report as multiline string
report = classification_report(y_test, y_pred)
logger.info(f"\nClassification Report:\n{report}")

roc_auc = roc_auc_score(y_test, y_prob)
logger.info(f"ROC-AUC Score: {roc_auc:.4f}")

# =========================================================
# SAVE MODEL
# =========================================================
logger.info("Saving model and encoders...")
try:
    joblib.dump(model, "models/fraud_model.pkl")
    joblib.dump(encoders, "models/label_encoders.pkl")
    logger.info("Model saved as models/fraud_model.pkl")
    logger.info("Encoders saved as models/label_encoders.pkl")
except Exception as e:
    logger.error(f"Failed to save model or encoders: {e}")
    raise

logger.info("Training pipeline finished successfully")