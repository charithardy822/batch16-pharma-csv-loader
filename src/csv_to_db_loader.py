
############################################################
# Script Name: csv_to_db_loader.py
#
# Objective:
# Automate the end-to-end ingestion of pharmaceutical order
# data from CSV files into a PostgreSQL database.
#
# The script validates incoming CSV files, cleans and
# transforms the data using Pandas, handles missing values
# and duplicate records, calculates net amounts after
# rebates, and loads the cleaned records into PostgreSQL.
#
# It also maintains an audit trail for every processed file,
# archives successfully processed files, rejects invalid
# files, and generates a detailed execution log.
#
# Batch: 16
# Created by: Thondamanati Charitha
#
# PSEUDOCODE:
# 1. Read configuration settings.
# 2. Configure logging and create required directories.
# 3. Connect to PostgreSQL.
# 4. Initialize database tables.
# 5. Identify and validate incoming CSV files.
# 6. Clean and transform CSV data.
# 7. Remove duplicate orders and calculate net amounts.
# 8. Load cleaned records into PostgreSQL.
# 9. Record audit details.
# 10. Archive successful files and reject invalid files.
############################################################

# Import required libraries
import configparser
import logging
import shutil
from pathlib import Path
from datetime import datetime

import pandas as pd
from sqlalchemy import create_engine, text, URL


# ==========================================================
# 1. READ CONFIGURATION SETTINGS
# ==========================================================

BASE_DIR = Path(__file__).resolve().parent.parent
CONFIG_FILE = BASE_DIR / "config" / "settings.ini"

config = configparser.ConfigParser()
config.read(CONFIG_FILE)

if not config.has_section("database"):
    raise RuntimeError("Database configuration is missing.")

if not config.has_section("paths"):
    raise RuntimeError("Path configuration is missing.")

DB_CONFIG = config["database"]

INCOMING_DIR = BASE_DIR / config["paths"]["incoming_dir"]
ARCHIVE_DIR = BASE_DIR / config["paths"]["archive_dir"]
REJECTED_DIR = BASE_DIR / config["paths"]["rejected_dir"]
SQL_FILE = BASE_DIR / config["paths"]["sql_init_file"]
# Generate a unique log filename for each execution
TIMESTAMP = datetime.now().strftime("%Y%m%d_%H%M%S")

LOG_FILE = BASE_DIR / "logs" / f"csv_to_db_loader_{TIMESTAMP}.log"

MIN_FILE_SIZE_KB = config.getfloat(
    "validation", "min_file_size_kb"
)

# Create required directories
for directory in [
    INCOMING_DIR,
    ARCHIVE_DIR,
    REJECTED_DIR,
    LOG_FILE.parent
]:
    directory.mkdir(parents=True, exist_ok=True)


# ==========================================================
# 2. CONFIGURE LOGGING
# ==========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(LOG_FILE, encoding="utf-8")
    ],
    force=True
)

logger = logging.getLogger(__name__)

start_time = datetime.now()

logger.info(
    "csv_to_db_loader.py started at %s",
    start_time.strftime("%d/%m/%Y %H:%M:%S")
)

logger.info("step_1: Reading configuration file started.")
logger.info("step_1 completed successfully.")


# ==========================================================
# 3. DATABASE CONNECTION
# ==========================================================

logger.info("step_2: Connecting to PostgreSQL started.")

engine = create_engine(
    URL.create(
        "postgresql+psycopg2",
        username=DB_CONFIG["user"],
        password=DB_CONFIG["password"],
        host=DB_CONFIG["host"],
        port=int(DB_CONFIG["port"]),
        database=DB_CONFIG["dbname"]
    )
)

try:
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))

    logger.info("step_2 completed successfully.")

except Exception:
    logger.exception("step_2 failed: PostgreSQL connection error.")
    raise


# ==========================================================
# 4. INITIALIZE DATABASE TABLES
# ==========================================================

def initialize_database():
    """Create database tables using the SQL initialization file."""

    logger.info("step_3: Initializing database tables started.")

    try:
        sql_script = SQL_FILE.read_text(encoding="utf-8")

        with engine.begin() as conn:
            conn.exec_driver_sql(sql_script)

        logger.info("step_3 completed successfully.")

    except Exception:
        logger.exception("step_3 failed: Database initialization error.")
        raise


# ==========================================================
# 5. AUDIT RECORD FUNCTION
# ==========================================================

def record_audit(
    conn, file_name, file_size_kb,
    status, rows_read, rows_loaded, remarks
):
    """Insert file-processing details into the audit table."""

    audit_query = text("""
        INSERT INTO csv_load_audit
        (file_name, file_size_kb, status,
         rows_read, rows_loaded, remarks)
        VALUES
        (:file_name, :file_size_kb, :status,
         :rows_read, :rows_loaded, :remarks)
    """)

    conn.execute(
        audit_query,
        {
            "file_name": file_name,
            "file_size_kb": file_size_kb,
            "status": status,
            "rows_read": rows_read,
            "rows_loaded": rows_loaded,
            "remarks": remarks
        }
    )


# ==========================================================
# 6. VALIDATE INCOMING CSV FILES
# ==========================================================

REQUIRED_COLUMNS = [
    "order_id",
    "hcp_name",
    "territory",
    "drug_code",
    "vials_qty",
    "unit_price",
    "rebate_pct",
    "order_date",
    "status"
]


def validate_file(file_path):
    """Validate CSV file size and required column names."""

    logger.info("step_5: Validating CSV file started.")

    file_size_kb = round(file_path.stat().st_size / 1024, 2)

    if file_size_kb < MIN_FILE_SIZE_KB:
        return (
            False,
            file_size_kb,
            "File size is below the minimum limit"
        )

    try:
        columns = pd.read_csv(file_path, nrows=0).columns

        columns = [
            str(column).strip().lower()
            for column in columns
        ]

        missing_columns = [
            column for column in REQUIRED_COLUMNS
            if column not in columns
        ]

        if missing_columns:
            return (
                False,
                file_size_kb,
                f"Missing required columns: {missing_columns}"
            )

    except Exception as e:
        return False, file_size_kb, f"CSV reading error: {e}"

    logger.info("step_5 completed successfully.")

    return True, file_size_kb, "File validation successful"


# ==========================================================
# 7. REJECT INVALID FILES
# ==========================================================

def reject_file(file_path, file_size_kb, remarks, rows_read=0):
    """Record rejected file details and move the file."""

    logger.info("Recording rejected file in audit table.")

    with engine.begin() as conn:
        record_audit(
            conn,
            file_path.name,
            file_size_kb,
            "REJECTED",
            rows_read,
            0,
            remarks
        )

    shutil.move(
        str(file_path),
        str(REJECTED_DIR / file_path.name)
    )

    logger.warning(
        "File rejected: %s | Reason: %s",
        file_path.name,
        remarks
    )


# ==========================================================
# 8. CLEAN AND TRANSFORM CSV DATA
# ==========================================================

def clean_data(file_path):
    """Clean, standardize and transform CSV records."""

    logger.info("step_6: Cleaning and transforming data started.")

    df = pd.read_csv(file_path)
    rows_read = len(df)

    # Standardize column names
    df.columns = [
        str(column).strip().lower()
        for column in df.columns
    ]

    # Remove whitespace and standardize text casing
    for column in df.select_dtypes(include=["object"]).columns:
        df[column] = df[column].apply(
            lambda value: value.strip().upper()
            if isinstance(value, str)
            else value
        )

    # Convert empty strings into missing values
    df = df.replace(r"^\s*$", pd.NA, regex=True)

    # Remove records missing order ID or drug code
    initial_rows = len(df)

    df = df.dropna(
        subset=["order_id", "drug_code"]
    )

    logger.info(
        "Rows removed due to missing order ID or drug code: %d",
        initial_rows - len(df)
    )

    # Convert numeric columns
    df["vials_qty"] = pd.to_numeric(
        df["vials_qty"], errors="coerce"
    )

    df["unit_price"] = pd.to_numeric(
        df["unit_price"], errors="coerce"
    )

    df["rebate_pct"] = pd.to_numeric(
        df["rebate_pct"], errors="coerce"
    ).fillna(0.0)

    # Remove records with invalid required numeric values
    df = df.dropna(
        subset=["vials_qty", "unit_price"]
    )

    df["vials_qty"] = df["vials_qty"].astype(int)
    df["unit_price"] = df["unit_price"].astype(float)

    # Standardize mixed date formats
    df["order_date"] = pd.to_datetime(
        df["order_date"],
        format="mixed",
        dayfirst=True,
        errors="coerce"
    ).dt.date

    df = df.dropna(subset=["order_date"])

    # Remove duplicate orders and keep the last occurrence
    before_duplicates = len(df)

    df = df.drop_duplicates(
        subset=["order_id"],
        keep="last"
    )

    logger.info(
        "Duplicate rows removed: %d",
        before_duplicates - len(df)
    )

    # Calculate net amount after rebate
    df["net_amount"] = (
        df["vials_qty"]
        * df["unit_price"]
        * (1 - df["rebate_pct"] / 100)
    ).round(2)

    # Rename status column
    df = df.rename(
        columns={"status": "order_status"}
    )

    # Select columns in database table order
    df = df[
        [
            "order_id",
            "hcp_name",
            "territory",
            "drug_code",
            "vials_qty",
            "unit_price",
            "rebate_pct",
            "net_amount",
            "order_date",
            "order_status"
        ]
    ]

    logger.info("step_6 completed successfully.")

    return df, rows_read


# ==========================================================
# 9. LOAD CLEANED DATA INTO POSTGRESQL
# ==========================================================

def load_data(df, file_path, file_size_kb, rows_read):
    """Load records and audit details in one transaction."""

    logger.info("step_7: Loading cleaned data into database started.")

    rows_loaded = len(df)

    with engine.begin() as conn:

        # Delete existing matching order IDs
        for order_id in df["order_id"].unique():
            conn.execute(
                text("""
                    DELETE FROM pharma_clean_orders
                    WHERE order_id = :order_id
                """),
                {"order_id": order_id}
            )

        # Insert cleaned records
        df.to_sql(
            name="pharma_clean_orders",
            con=conn,
            if_exists="append",
            index=False
        )

        # Record successful loading in audit table
        logger.info("step_8: Recording audit details started.")

        record_audit(
            conn,
            file_path.name,
            file_size_kb,
            "SUCCESS",
            rows_read,
            rows_loaded,
            "CSV validated, cleaned and loaded successfully"
        )

        logger.info("step_8 completed successfully.")

    logger.info(
        "Rows successfully loaded into database: %d",
        rows_loaded
    )

    logger.info("step_7 completed successfully.")


# ==========================================================
# 10. PROCESS EACH CSV FILE
# ==========================================================

def process_file(file_path):
    """Perform the complete processing workflow for one file."""

    logger.info("--------------------------------------------")
    logger.info("Processing file: %s", file_path.name)

    # Validate incoming file
    is_valid, file_size_kb, remarks = validate_file(file_path)

    if not is_valid:
        reject_file(file_path, file_size_kb, remarks)
        return

    rows_read = 0

    # Clean and transform data
    try:
        df, rows_read = clean_data(file_path)

        if df.empty:
            reject_file(
                file_path,
                file_size_kb,
                "No valid records available after data cleaning",
                rows_read
            )
            return

    except Exception as e:
        logger.exception("Data cleaning failed.")

        reject_file(
            file_path,
            file_size_kb,
            f"Data cleaning failed: {e}",
            rows_read
        )
        return

    # Load data into PostgreSQL
    try:
        load_data(
            df,
            file_path,
            file_size_kb,
            rows_read
        )

    except Exception as e:
        logger.exception("Database loading failed.")

        reject_file(
            file_path,
            file_size_kb,
            f"Database loading failed: {e}",
            rows_read
        )
        return

    # Archive successfully processed file
    try:
        logger.info("step_9: Archiving processed file started.")

        shutil.move(
            str(file_path),
            str(ARCHIVE_DIR / file_path.name)
        )

        logger.info("step_9 completed successfully.")

    except Exception:
        logger.exception("File archiving failed.")


# ==========================================================
# 11. MAIN EXECUTION
# ==========================================================

def main():
    """Execute the complete CSV ingestion pipeline."""

    try:
        initialize_database()

        logger.info("step_4: Reading incoming CSV files started.")

        csv_files = list(INCOMING_DIR.glob("*.csv"))

        logger.info(
            "Total CSV files identified: %d",
            len(csv_files)
        )

        logger.info("step_4 completed successfully.")

        if not csv_files:
            logger.info("No CSV files found in incoming folder.")
            return

        for file_path in csv_files:
            process_file(file_path)

    except Exception:
        logger.exception("CSV ingestion pipeline failed.")

    finally:
        end_time = datetime.now()

        logger.info(
            "csv_to_db_loader.py completed at %s",
            end_time.strftime("%d/%m/%Y %H:%M:%S")
        )

        logger.info(
            "Total execution time: %s",
            end_time - start_time
        )

        engine.dispose()


# ==========================================================
# 12. SCRIPT ENTRY POINT
# ==========================================================

if __name__ == "__main__":
    main()
