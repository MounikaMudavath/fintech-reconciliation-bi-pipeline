
"""
MULTI-CURRENCY FINTECH RECONCILIATION & BI PIPELINE
===================================================

Technology:
    Python | Pandas | SQLite | PostgreSQL | SQL | Power BI

Features:
    1. SQLite user-history extraction
    2. FX data validation and safe forward filling
    3. Unstructured server-log parsing
    4. Transaction data-quality validation
    5. Rejected-record tracking
    6. PostgreSQL staging and transactional refresh
    7. Exact source-record duplicate detection
    8. Latest user-status resolution
    9. EUR/USD conversion
    10. Financial exception classification
    11. Business KPI calculations
    12. Daily transaction reporting
    13. Structured logging

Run:
    python -m py_compile proj1.py
    python proj1.py

Requirements:
    pip install pandas sqlalchemy psycopg2-binary
"""

import os
import re
import sys
import csv
import json
import ast
import time
import hashlib
import logging
import sqlite3

from pathlib import Path

import pandas as pd

from sqlalchemy import text


# =========================================================
# 1. PROJECT CONFIGURATION
# =========================================================

BASE_DIR = Path(__file__).resolve().parent

DATA_DIR = BASE_DIR / "data"
OUTPUT_DIR = BASE_DIR / "output"
LOG_DIR = BASE_DIR / "logs"

RAW_LOG_PATH = DATA_DIR / "Raw_Server_Log.csv"
SQLITE_DB_PATH = DATA_DIR / "users.db"
FX_CSV_PATH = DATA_DIR / "eur_to_usd.csv"

FX_MAX_STALENESS_DAYS = 4

SCHEMA_NAME = "fintech"

LOG_FILE = LOG_DIR / "pipeline.log"

# Preserve your original database configuration.
sys.path.append(str(BASE_DIR.parent))

from db_config import get_engine, init_schema


# =========================================================
# 2. DIRECTORY INITIALIZATION
# =========================================================

for directory in [OUTPUT_DIR, LOG_DIR]:
    directory.mkdir(parents=True, exist_ok=True)


# =========================================================
# 3. LOGGING CONFIGURATION
# =========================================================

def setup_logging():

    logger = logging.getLogger("fintech_pipeline")
    logger.setLevel(logging.INFO)

    if not logger.handlers:

        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | "
            "%(name)s | %(message)s"
        )

        file_handler = logging.FileHandler(
            LOG_FILE,
            encoding="utf-8"
        )

        console_handler = logging.StreamHandler()

        file_handler.setFormatter(formatter)
        console_handler.setFormatter(formatter)

        logger.addHandler(file_handler)
        logger.addHandler(console_handler)

    return logger


logger = setup_logging()


# =========================================================
# 4. SOURCE FILE VALIDATION
# =========================================================

def validate_source_files():

    required_files = [
        RAW_LOG_PATH,
        SQLITE_DB_PATH,
        FX_CSV_PATH
    ]

    missing_files = [
        str(path)
        for path in required_files
        if not path.is_file()
    ]

    if missing_files:

        raise FileNotFoundError(
            f"Missing source files: {missing_files}"
        )

    logger.info("All source files successfully validated.")


# =========================================================
# 5. SQLITE USER DATA EXTRACTION
# =========================================================

def load_users_from_sqlite(db_path: Path) -> pd.DataFrame:

    """
    Extract user status history from SQLite.

    Expected columns:
        user_id, name, status, updated_at
    """

    logger.info("Extracting user data from SQLite.")

    query = """
        SELECT
            user_id,
            name,
            status,
            updated_at
        FROM users;
    """

    with sqlite3.connect(str(db_path)) as connection:

        users_df = pd.read_sql_query(
            query,
            connection
        )

    required_columns = {
        "user_id",
        "name",
        "status",
        "updated_at"
    }

    missing = required_columns - set(users_df.columns)

    if missing:

        raise ValueError(
            f"Missing SQLite columns: {missing}"
        )

    users_df["user_id"] = (
        users_df["user_id"]
        .astype("string")
        .str.strip()
    )

    users_df["name"] = (
        users_df["name"].astype("string")
    )

    users_df["status"] = (
        users_df["status"]
        .astype("string")
        .str.strip()
    )

    users_df["updated_at"] = pd.to_datetime(
        users_df["updated_at"],
        errors="coerce"
    )

    invalid_mask = (
        users_df["user_id"].isna()
        | users_df["user_id"].eq("")
        | users_df["updated_at"].isna()
        | users_df["status"].isna()
        | users_df["status"].eq("")
    )

    invalid_count = int(invalid_mask.sum())

    if invalid_count:

        logger.warning(
            "Found %s invalid user-history records.",
            invalid_count
        )

        users_df = users_df.loc[
            ~invalid_mask
        ].copy()

    if users_df.empty:

        raise ValueError(
            "No valid user-history records found."
        )

    logger.info(
        "Extracted %s valid user-history records.",
        len(users_df)
    )

    return users_df


# =========================================================
# 6. FOREIGN EXCHANGE RATE PROCESSING
# =========================================================

def load_and_ffill_fx(
    fx_path: Path,
    max_staleness_days: int = FX_MAX_STALENESS_DAYS
) -> pd.DataFrame:

    """
    Load EUR/USD exchange rates.

    Improvements:
        - Date validation
        - Duplicate-date validation
        - Complete daily calendar
        - Forward filling only
        - No backward filling
        - Imputation tracking
        - Rate staleness tracking
    """

    logger.info("Loading EUR/USD exchange-rate data.")

    if max_staleness_days < 0:
        raise ValueError(
            "max_staleness_days cannot be negative."
        )

    fx_df = pd.read_csv(fx_path)

    required_columns = {
        "Date",
        "EUR_to_USD"
    }

    missing = required_columns - set(fx_df.columns)

    if missing:

        raise ValueError(
            f"Missing FX columns: {missing}"
        )

    if fx_df.empty:

        raise ValueError("FX dataset is empty.")

    fx_df["Date"] = pd.to_datetime(
        fx_df["Date"],
        errors="coerce"
    )

    fx_df["EUR_to_USD"] = pd.to_numeric(
        fx_df["EUR_to_USD"],
        errors="coerce"
    )

    if fx_df["Date"].isna().any():

        raise ValueError(
            "Invalid dates found in FX dataset."
        )

    if fx_df["Date"].dt.normalize().duplicated().any():

        raise ValueError(
            "Duplicate dates found in FX dataset."
        )

    fx_df["Date"] = fx_df["Date"].dt.normalize()

    if (
        fx_df["EUR_to_USD"].dropna() <= 0
    ).any():

        raise ValueError(
            "EUR/USD exchange rates must be positive."
        )

    fx_df = (
        fx_df.sort_values("Date")
        .set_index("Date")
    )

    # Create a complete daily calendar.
    calendar = pd.date_range(
        start=fx_df.index.min(),
        end=fx_df.index.max(),
        freq="D"
    )

    fx_df = fx_df.reindex(calendar)

    fx_df.index.name = "Date"

    # Identify originally missing rates.
    original_missing = (
        fx_df["EUR_to_USD"].isna()
    )

    # Track the date of the original exchange rate.
    source_dates = pd.Series(
        fx_df.index.where(
            fx_df["EUR_to_USD"].notna()
        ),
        index=fx_df.index
    )

    # Forward-fill only.
    fx_df["EUR_to_USD"] = (
        fx_df["EUR_to_USD"].ffill(
            limit=max_staleness_days
        )
    )

    source_dates = source_dates.ffill(
        limit=max_staleness_days
    )

    # Identify imputed rates.
    fx_df["rate_imputed"] = (
        original_missing
        & fx_df["EUR_to_USD"].notna()
    )

    # Calculate rate age safely.
    fx_df["rate_age_days"] = (
        pd.Series(
            fx_df.index,
            index=fx_df.index
        )
        .sub(source_dates)
        .dt.days
    )

    fx_df["tx_date"] = (
        fx_df.index.strftime("%Y-%m-%d")
    )

    result = fx_df.reset_index(drop=True)

    unresolved = int(
        result["EUR_to_USD"].isna().sum()
    )

    imputed = int(
        result["rate_imputed"].sum()
    )

    logger.info(
        "FX records: %s | Imputed: %s | Unresolved: %s",
        len(result),
        imputed,
        unresolved
    )

    return result[
        [
            "tx_date",
            "EUR_to_USD",
            "rate_imputed",
            "rate_age_days"
        ]
    ]


# =========================================================
# 7. RAW SERVER LOG PARSING
# =========================================================

LOG_PATTERN = re.compile(
    r"\[(?P<timestamp>\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})\]"
    r"\s+(?P<level>INFO|ERROR):"
    r".*?payload=(?P<payload>\{.*\})\s*$"
)


def parse_payload(payload_text: str) -> dict:

    """
    Parse JSON or Python-literal dictionary payloads.
    """

    try:

        payload = json.loads(payload_text)

    except json.JSONDecodeError:

        payload = ast.literal_eval(payload_text)

    if not isinstance(payload, dict):

        raise ValueError(
            "Log payload must be a dictionary."
        )

    return payload


def parse_raw_server_logs(
    log_path: Path
) -> tuple[pd.DataFrame, pd.DataFrame, float]:

    """
    Parse unstructured server logs.

    Supports:
        u or user_id
        item_code
        eur_val or failed_val

    Exact source-line hashes identify repeated log content.
    They do not establish business-level transaction identity.
    """

    logger.info("Starting server-log parsing.")

    start_time = time.perf_counter()

    records = []
    rejected = []

    with open(
        log_path,
        "r",
        encoding="utf-8",
        errors="replace",
        newline=""
    ) as file:

        for line_number, raw_line in enumerate(
            file,
            start=1
        ):

            cleaned = raw_line.rstrip("\r\n")

            if not cleaned.strip():
                continue

            # Parse a CSV-quoted single-column record.
            try:

                csv_row = next(
                    csv.reader([cleaned])
                )

                if len(csv_row) == 1:
                    cleaned = csv_row[0]

            except (csv.Error, StopIteration):
                pass

            cleaned = cleaned.strip()

            if cleaned.lower() == "raw_server_log":
                continue

            match = LOG_PATTERN.search(cleaned)

            if not match:

                rejected.append({

                    "source_line_number": line_number,

                    "raw_record": raw_line.rstrip(),

                    "rejection_reason": "INVALID_LOG_FORMAT"

                })

                continue

            try:

                timestamp = pd.to_datetime(
                    match.group("timestamp"),
                    errors="raise"
                )

                level = match.group("level")

                payload = parse_payload(
                    match.group("payload")
                )

                user_id = payload.get(
                    "u",
                    payload.get("user_id")
                )

                item_code = payload.get("item_code")

                if "eur_val" in payload:

                    val_type = "eur_val"

                    amount = payload["eur_val"]

                elif "failed_val" in payload:

                    val_type = "failed_val"

                    amount = payload["failed_val"]

                else:

                    raise ValueError(
                        "Missing transaction amount field."
                    )

                amount = float(amount)

                if not pd.notna(amount) or not abs(amount) < float("inf"):

                    raise ValueError(
                        "Transaction amount must be finite."
                    )

                if user_id is None or item_code is None:

                    raise ValueError(
                        "Missing user_id or item_code."
                    )

                user_id = str(user_id).strip()

                item_code = str(item_code).strip()

                if not user_id or not item_code:

                    raise ValueError(
                        "Empty user_id or item_code."
                    )

                # Hash exact source content.
                source_hash = hashlib.sha256(
                    cleaned.encode("utf-8")
                ).hexdigest()

                records.append({

                    "source_line_number": line_number,

                    "source_record_hash": source_hash,

                    "timestamp": timestamp,

                    "tx_date": timestamp.strftime(
                        "%Y-%m-%d"
                    ),

                    "level": level,

                    "user_id": user_id,

                    "item_code": item_code,

                    "val_type": val_type,

                    "amount": amount

                })

            except (
                ValueError,
                TypeError,
                SyntaxError,
                KeyError,
                OverflowError
            ) as error:

                rejected.append({

                    "source_line_number": line_number,

                    "raw_record": raw_line.rstrip(),

                    "rejection_reason": str(error)

                })

    elapsed = round(
        time.perf_counter() - start_time,
        3
    )

    log_columns = [
        "source_line_number",
        "source_record_hash",
        "timestamp",
        "tx_date",
        "level",
        "user_id",
        "item_code",
        "val_type",
        "amount"
    ]

    rejected_columns = [
        "source_line_number",
        "raw_record",
        "rejection_reason"
    ]

    logs_df = pd.DataFrame(
        records,
        columns=log_columns
    )

    rejected_df = pd.DataFrame(
        rejected,
        columns=rejected_columns
    )

    logger.info(
        "Parsed %s valid records in %s seconds.",
        len(logs_df),
        elapsed
    )

    logger.info(
        "Rejected %s malformed log records.",
        len(rejected_df)
    )

    if logs_df.empty:

        raise ValueError(
            "No valid transaction logs were parsed. "
            "Check the original log format."
        )

    return logs_df, rejected_df, elapsed


# =========================================================
# 8. TRANSACTION DATA-QUALITY VALIDATION
# =========================================================

def validate_transactions(
    df: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:

    """
    Validate parsed transactions.

    Invalid records are preserved separately.
    """

    logger.info(
        "Running transaction data-quality checks."
    )

    required_columns = [
        "source_line_number",
        "source_record_hash",
        "timestamp",
        "tx_date",
        "level",
        "user_id",
        "item_code",
        "val_type",
        "amount"
    ]

    missing = set(required_columns) - set(df.columns)

    if missing:

        raise ValueError(
            f"Missing transaction columns: {missing}"
        )

    validated = df.copy()

    validated["timestamp"] = pd.to_datetime(
        validated["timestamp"],
        errors="coerce"
    )

    validated["amount"] = pd.to_numeric(
        validated["amount"],
        errors="coerce"
    )

    validated["user_id"] = (
        validated["user_id"]
        .astype("string")
        .str.strip()
    )

    validated["item_code"] = (
        validated["item_code"]
        .astype("string")
        .str.strip()
    )

    # Recalculate date from timestamp.
    validated["tx_date"] = (
        validated["timestamp"]
        .dt.strftime("%Y-%m-%d")
    )

    amount_valid = (
        validated["amount"].notna()
        & (validated["amount"] >= 0)
        & (validated["amount"] != float("inf"))
    )

    valid_mask = (

        validated["timestamp"].notna()

        & validated["user_id"].notna()

        & validated["user_id"].ne("")

        & validated["item_code"].notna()

        & validated["item_code"].ne("")

        & amount_valid

        & validated["source_record_hash"].notna()

        & validated["level"].isin(
            ["INFO", "ERROR"]
        )

        & validated["val_type"].isin(
            ["eur_val", "failed_val"]
        )

    )

    valid_records = validated.loc[
        valid_mask
    ].copy()

    rejected_records = validated.loc[
        ~valid_mask
    ].copy()

    if not rejected_records.empty:

        rejected_records["rejection_reason"] = (
            "TRANSACTION_DATA_QUALITY_FAILURE"
        )

    logger.info(
        "Valid transactions: %s | Rejected transactions: %s",
        len(valid_records),
        len(rejected_records)
    )

    return valid_records, rejected_records


# =========================================================
# 9. POSTGRESQL TABLE CREATION AND LOADING
# =========================================================

def load_tables_to_postgres(
    engine,
    users_df: pd.DataFrame,
    fx_df: pd.DataFrame,
    logs_df: pd.DataFrame
):

    """
    Load source data into PostgreSQL staging tables.

    Performs a transactional full refresh of target tables.

    Important:
        This is not yet an incremental ingestion process.
        Existing target records are replaced by the new snapshot.
    """

    logger.info(
        "Loading source data into PostgreSQL."
    )

    schema = SCHEMA_NAME

    # Create or replace staging tables.
    users_df.to_sql(
        "stg_users_history",
        engine,
        schema=schema,
        if_exists="replace",
        index=False,
        chunksize=5000
    )

    fx_df.to_sql(
        "stg_fx_rates",
        engine,
        schema=schema,
        if_exists="replace",
        index=False,
        chunksize=5000
    )

    logs_df.to_sql(
        "stg_parsed_transactions",
        engine,
        schema=schema,
        if_exists="replace",
        index=False,
        chunksize=5000
    )

    # Create and migrate target tables.
    with engine.begin() as connection:

        connection.execute(text("""
            CREATE TABLE IF NOT EXISTS fintech.users_history (
                user_id TEXT,
                name TEXT,
                status TEXT,
                updated_at TIMESTAMP
            );
        """))

        connection.execute(text("""
            CREATE TABLE IF NOT EXISTS fintech.fx_rates (
                tx_date TEXT,
                "EUR_to_USD" DOUBLE PRECISION,
                rate_imputed BOOLEAN,
                rate_age_days DOUBLE PRECISION
            );
        """))

        connection.execute(text("""
            CREATE TABLE IF NOT EXISTS fintech.parsed_transactions (
                source_line_number BIGINT,
                source_record_hash TEXT,
                timestamp TIMESTAMP,
                tx_date TEXT,
                level TEXT,
                user_id TEXT,
                item_code TEXT,
                val_type TEXT,
                amount DOUBLE PRECISION
            );
        """))

        # Migrate existing tables safely.
        connection.execute(text("""
            ALTER TABLE fintech.fx_rates
            ADD COLUMN IF NOT EXISTS rate_imputed BOOLEAN;
        """))

        connection.execute(text("""
            ALTER TABLE fintech.fx_rates
            ADD COLUMN IF NOT EXISTS rate_age_days DOUBLE PRECISION;
        """))

        connection.execute(text("""
            ALTER TABLE fintech.parsed_transactions
            ADD COLUMN IF NOT EXISTS source_line_number BIGINT;
        """))

        connection.execute(text("""
            ALTER TABLE fintech.parsed_transactions
            ADD COLUMN IF NOT EXISTS source_record_hash TEXT;
        """))

        # Remove old analytical view before replacing it.
        connection.execute(text("""
            DROP VIEW IF EXISTS fintech.vw_reconciliation_bi;
        """))

        # Refresh target tables in a single transaction.
        connection.execute(text("""
            TRUNCATE TABLE
                fintech.users_history,
                fintech.fx_rates,
                fintech.parsed_transactions;
        """))

        connection.execute(text("""
            INSERT INTO fintech.users_history
            (
                user_id,
                name,
                status,
                updated_at
            )
            SELECT
                user_id,
                name,
                status,
                updated_at
            FROM fintech.stg_users_history;
        """))

        connection.execute(text("""
            INSERT INTO fintech.fx_rates
            (
                tx_date,
                "EUR_to_USD",
                rate_imputed,
                rate_age_days
            )
            SELECT
                tx_date,
                "EUR_to_USD",
                rate_imputed,
                rate_age_days
            FROM fintech.stg_fx_rates;
        """))

        connection.execute(text("""
            INSERT INTO fintech.parsed_transactions
            (
                source_line_number,
                source_record_hash,
                timestamp,
                tx_date,
                level,
                user_id,
                item_code,
                val_type,
                amount
            )
            SELECT
                source_line_number,
                source_record_hash,
                timestamp,
                tx_date,
                level,
                user_id,
                item_code,
                val_type,
                amount
            FROM fintech.stg_parsed_transactions;
        """))

        # Performance indexes.
        connection.execute(text("""
            CREATE INDEX IF NOT EXISTS
            idx_pg_users_uid
            ON fintech.users_history(user_id);
        """))

        connection.execute(text("""
            CREATE INDEX IF NOT EXISTS
            idx_pg_users_updated
            ON fintech.users_history(user_id, updated_at DESC);
        """))

        connection.execute(text("""
            CREATE INDEX IF NOT EXISTS
            idx_pg_tx_uid
            ON fintech.parsed_transactions(user_id);
        """))

        connection.execute(text("""
            CREATE INDEX IF NOT EXISTS
            idx_pg_tx_date
            ON fintech.parsed_transactions(tx_date);
        """))

        connection.execute(text("""
            CREATE INDEX IF NOT EXISTS
            idx_pg_tx_hash
            ON fintech.parsed_transactions(source_record_hash);
        """))

    logger.info(
        "PostgreSQL staging and source-table refresh completed."
    )


# =========================================================
# 10. SQL RECONCILIATION VIEW
# =========================================================

def create_reconciliation_view(engine):

    """
    Create transaction-level reconciliation analytics.

    All exception flags are retained independently.
    Primary status is assigned using defined precedence.
    """

    logger.info(
        "Creating PostgreSQL reconciliation view."
    )

    with engine.begin() as connection:

        connection.execute(text("""
            CREATE OR REPLACE VIEW
            fintech.vw_reconciliation_bi AS

            WITH latest_users AS (

                SELECT
                    user_id,
                    name,
                    status AS current_user_status,
                    updated_at,

                    ROW_NUMBER() OVER (
                        PARTITION BY user_id
                        ORDER BY updated_at DESC
                    ) AS rn

                FROM fintech.users_history

            ),

            dedup_tx AS (

                SELECT

                    source_line_number,
                    source_record_hash,
                    timestamp,
                    tx_date,
                    level,
                    user_id,
                    item_code,
                    val_type,
                    amount,

                    ROW_NUMBER() OVER (

                        PARTITION BY source_record_hash

                        ORDER BY source_line_number

                    ) AS dup_rn

                FROM fintech.parsed_transactions

            ),

            reconciliation_base AS (

                SELECT

                    t.source_line_number,

                    t.source_record_hash,

                    t.timestamp,

                    t.tx_date,

                    t.level,

                    t.user_id,

                    u.name AS user_name,

                    u.current_user_status AS raw_user_status,

                    COALESCE(
                        u.current_user_status,
                        'UNREGISTERED_USER'
                    ) AS user_status,

                    t.item_code,

                    t.val_type,

                    t.amount AS eur_amount,

                    f."EUR_to_USD" AS fx_rate,

                    ROUND(
                        (
                            t.amount * f."EUR_to_USD"
                        )::numeric,
                        2
                    ) AS usd_amount,

                    COALESCE(
                        f.rate_imputed,
                        FALSE
                    ) AS rate_imputed,

                    f.rate_age_days,

                    (t.dup_rn > 1) AS is_duplicate,

                    (
                        t.level = 'ERROR'
                        OR t.val_type = 'failed_val'
                    ) AS is_failed,

                    (u.user_id IS NULL) AS is_orphan_user,

                    COALESCE(
                        u.current_user_status IN (
                            'Suspended',
                            'Pending'
                        ),
                        FALSE
                    ) AS is_restricted_user,

                    (f."EUR_to_USD" IS NULL) AS is_missing_fx

                FROM dedup_tx t

                LEFT JOIN latest_users u

                    ON t.user_id = u.user_id

                    AND u.rn = 1

                LEFT JOIN fintech.fx_rates f

                    ON t.tx_date = f.tx_date

            )

            SELECT

                *,

                CASE

                    WHEN is_duplicate
                        THEN 'DUPLICATE_LOG_ENTRY'

                    WHEN is_failed
                        THEN 'FAILED_TRANSACTION'

                    WHEN is_orphan_user
                        THEN 'ORPHAN_UNREGISTERED_USER'

                    WHEN is_restricted_user
                        THEN 'NON_ACTIVE_USER_TXN'

                    WHEN is_missing_fx
                        THEN 'MISSING_FX_RATE'

                    ELSE 'VALID_RECONCILED'

                END AS reconciliation_status

            FROM reconciliation_base;

        """))

    logger.info(
        "Reconciliation view created successfully."
    )


# =========================================================
# 11. RECONCILIATION RESULT EXTRACTION
# =========================================================

def load_reconciliation_results(
    engine
) -> pd.DataFrame:

    logger.info(
        "Extracting reconciliation results."
    )

    query = """
        SELECT *
        FROM fintech.vw_reconciliation_bi;
    """

    recon_df = pd.read_sql(
        text(query),
        engine
    )

    if recon_df.empty:

        raise ValueError(
            "Reconciliation view returned no records."
        )

    logger.info(
        "Retrieved %s reconciliation records.",
        len(recon_df)
    )

    return recon_df


# =========================================================
# 12. BUSINESS KPI CALCULATIONS
# =========================================================

def calculate_reconciliation_kpis(
    recon_df: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:

    """
    Calculate business-level reconciliation KPIs.

    Primary-status categories are mutually exclusive.
    Exception flags can overlap.
    """

    logger.info(
        "Calculating reconciliation KPIs."
    )

    # Exception status summary.
    summary_df = (

        recon_df.groupby(
            "reconciliation_status",
            as_index=False
        )

        .agg(

            transaction_count=(
                "source_line_number",
                "size"
            ),

            total_eur=(
                "eur_amount",
                "sum"
            ),

            total_usd=(
                "usd_amount",
                "sum"
            )

        )

        .sort_values(
            "transaction_count",
            ascending=False
        )

    )

    total_transactions = len(recon_df)

    summary_df["share_pct"] = (

        summary_df["transaction_count"]

        / total_transactions

        * 100

    ).round(2)

    summary_df["total_eur"] = (
        summary_df["total_eur"].round(2)
    )

    summary_df["total_usd"] = (
        summary_df["total_usd"].round(2)
    )

    # Business-level indicators.
    valid_count = int(
        (
            recon_df["reconciliation_status"]
            == "VALID_RECONCILED"
        ).sum()
    )

    failed_count = int(
        recon_df["is_failed"].sum()
    )

    restricted_count = int(
        recon_df["is_restricted_user"].sum()
    )

    duplicate_count = int(
        recon_df["is_duplicate"].sum()
    )

    orphan_count = int(
        recon_df["is_orphan_user"].sum()
    )

    missing_fx_count = int(
        recon_df["is_missing_fx"].sum()
    )

    success_rate = round(
        valid_count / total_transactions * 100,
        2
    )

    kpi_df = pd.DataFrame({

        "metric": [

            "Total Transactions",

            "Valid Reconciled Transactions",

            "Failed Transactions",

            "Restricted Account Transactions",

            "Duplicate Source Records",

            "Unregistered User Transactions",

            "Missing FX Transactions",

            "Reconciliation Success Rate"

        ],

        "value": [

            total_transactions,

            valid_count,

            failed_count,

            restricted_count,

            duplicate_count,

            orphan_count,

            missing_fx_count,

            success_rate

        ]

    })

    return summary_df, kpi_df


# =========================================================
# 13. DAILY BUSINESS REPORTING
# =========================================================

def generate_daily_report(
    recon_df: pd.DataFrame
) -> pd.DataFrame:

    """
    Generate daily transaction and exception metrics.

    Exception flags are independent and may overlap.
    """

    daily_df = (

        recon_df.groupby(
            "tx_date",
            as_index=False
        )

        .agg(

            total_transactions=(
                "source_line_number",
                "size"
            ),

            total_eur=(
                "eur_amount",
                "sum"
            ),

            total_usd=(
                "usd_amount",
                "sum"
            ),

            valid_transactions=(
                "reconciliation_status",
                lambda x: (
                    x == "VALID_RECONCILED"
                ).sum()
            ),

            failed_transactions=(
                "is_failed",
                "sum"
            ),

            restricted_transactions=(
                "is_restricted_user",
                "sum"
            ),

            duplicate_transactions=(
                "is_duplicate",
                "sum"
            ),

            orphan_transactions=(
                "is_orphan_user",
                "sum"
            ),

            missing_fx_transactions=(
                "is_missing_fx",
                "sum"
            )

        )

        .sort_values("tx_date")

    )

    daily_df["total_eur"] = (
        daily_df["total_eur"].round(2)
    )

    daily_df["total_usd"] = (
        daily_df["total_usd"].round(2)
    )

    daily_df["success_rate_pct"] = (
        daily_df["valid_transactions"]
        / daily_df["total_transactions"]
        * 100
    ).round(2)

    return daily_df


# =========================================================
# 14. REJECTED RECORD CONSOLIDATION
# =========================================================

def prepare_rejected_records(
    rejected_logs_df: pd.DataFrame,
    rejected_transactions_df: pd.DataFrame
) -> pd.DataFrame:

    """
    Combine rejected source records for reporting.
    """

    rejected_log_output = rejected_logs_df.copy()

    if not rejected_log_output.empty:

        rejected_log_output["rejection_stage"] = (
            "LOG_PARSING"
        )

    rejected_transaction_output = (
        rejected_transactions_df.copy()
    )

    if not rejected_transaction_output.empty:

        rejected_transaction_output["rejection_stage"] = (
            "TRANSACTION_VALIDATION"
        )

    rejected_log_output = (
        rejected_log_output.reindex(
            columns=[
                "source_line_number",
                "raw_record",
                "rejection_reason",
                "rejection_stage"
            ]
        )
    )

    rejected_transaction_output = (
        rejected_transaction_output.reindex(
            columns=[
                "source_line_number",
                "raw_record",
                "rejection_reason",
                "rejection_stage"
            ]
        )
    )

    return pd.concat(
        [
            rejected_log_output,
            rejected_transaction_output
        ],
        ignore_index=True
    )


# =========================================================
# 15. REPORT EXPORT
# =========================================================

def export_reports(
    recon_df: pd.DataFrame,
    summary_df: pd.DataFrame,
    kpi_df: pd.DataFrame,
    daily_df: pd.DataFrame,
    rejected_df: pd.DataFrame
):

    logger.info(
        "Exporting business intelligence datasets."
    )

    reports = {

        "reconciled_transactions_bi.csv":
            recon_df,

        "reconciliation_summary.csv":
            summary_df,

        "business_kpis.csv":
            kpi_df,

        "daily_transaction_report.csv":
            daily_df,

        "rejected_records.csv":
            rejected_df

    }

    for filename, dataframe in reports.items():

        output_path = OUTPUT_DIR / filename

        dataframe.to_csv(
            output_path,
            index=False
        )

        logger.info(
            "Exported %s records to %s",
            len(dataframe),
            output_path
        )


# =========================================================
# 16. PIPELINE EXECUTION
# =========================================================

def main():

    pipeline_start = time.perf_counter()

    logger.info("=" * 65)

    logger.info(
        "STARTING FINTECH RECONCILIATION PIPELINE"
    )

    logger.info("=" * 65)

    engine = None

    try:

        # STEP 1: Validate source files.
        validate_source_files()

        # STEP 2: Extract user history.
        users_df = load_users_from_sqlite(
            SQLITE_DB_PATH
        )

        # STEP 3: Load and validate FX data.
        fx_df = load_and_ffill_fx(
            FX_CSV_PATH
        )

        # STEP 4: Parse server logs.
        (
            logs_df,
            rejected_logs_df,
            parse_seconds
        ) = parse_raw_server_logs(
            RAW_LOG_PATH
        )

        # STEP 5: Validate transactions.
        (
            valid_logs_df,
            rejected_transactions_df
        ) = validate_transactions(
            logs_df
        )

        if valid_logs_df.empty:

            raise ValueError(
                "No valid transactions remain after validation."
            )

        # STEP 6: Initialize PostgreSQL.
        logger.info(
            "Initializing PostgreSQL fintech schema."
        )

        engine = get_engine()

        init_schema(
            engine,
            SCHEMA_NAME
        )

        # STEP 7: Load PostgreSQL tables.
        load_tables_to_postgres(
            engine,
            users_df,
            fx_df,
            valid_logs_df
        )

        # STEP 8: Create reconciliation view.
        create_reconciliation_view(
            engine
        )

        # STEP 9: Extract reconciliation results.
        recon_df = load_reconciliation_results(
            engine
        )

        # STEP 10: Calculate business KPIs.
        (
            summary_df,
            kpi_df
        ) = calculate_reconciliation_kpis(
            recon_df
        )

        # STEP 11: Generate daily reporting.
        daily_df = generate_daily_report(
            recon_df
        )

        # STEP 12: Consolidate rejected records.
        rejected_df = prepare_rejected_records(
            rejected_logs_df,
            rejected_transactions_df
        )

        # STEP 13: Export analytical datasets.
        export_reports(
            recon_df,
            summary_df,
            kpi_df,
            daily_df,
            rejected_df
        )

        # STEP 14: Execution metrics.
        total_seconds = round(
            time.perf_counter() - pipeline_start,
            3
        )

        logger.info("=" * 65)

        logger.info(
            "FINTECH RECONCILIATION PIPELINE COMPLETED"
        )

        logger.info(
            "User-history records: %s",
            len(users_df)
        )

        logger.info(
            "FX calendar records: %s",
            len(fx_df)
        )

        logger.info(
            "Parsed valid log records: %s",
            len(logs_df)
        )

        logger.info(
            "Validated transactions: %s",
            len(valid_logs_df)
        )

        logger.info(
            "Rejected records: %s",
            len(rejected_df)
        )

        logger.info(
            "Reconciliation records: %s",
            len(recon_df)
        )

        logger.info(
            "Parsing duration: %s seconds",
            parse_seconds
        )

        logger.info(
            "Total execution duration: %s seconds",
            total_seconds
        )

        logger.info("=" * 65)

        print("\nRECONCILIATION SUMMARY\n")

        print(
            summary_df.to_string(index=False)
        )

        print("\nBUSINESS KPIs\n")

        print(
            kpi_df.to_string(index=False)
        )

        print(
            f"\nReports saved to: {OUTPUT_DIR}"
        )

        return recon_df

    except Exception:

        logger.exception(
            "FINTECH RECONCILIATION PIPELINE FAILED."
        )

        raise

    finally:

        if engine is not None:
            engine.dispose()


# =========================================================
# 17. APPLICATION ENTRY POINT
# =========================================================

if __name__ == "__main__":

    main()
