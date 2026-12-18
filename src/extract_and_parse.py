import re
import time
import sqlite3
import pandas as pd

def extract_sqlite_users(db_path: str) -> pd.DataFrame:
    """Extracts slowly changing user account statuses from SQLite."""
    conn = sqlite3.connect(db_path)
    df = pd.read_sql_query("SELECT user_id, name, status, updated_at FROM users;", conn)
    conn.close()
    df["updated_at"] = pd.to_datetime(df["updated_at"])
    return df

def extract_and_clean_fx(fx_path: str) -> tuple[pd.DataFrame, int]:
    """Loads daily EUR_to_USD rates and forward-fills weekend/holiday gaps."""
    df = pd.read_csv(fx_path)
    df["Date"] = pd.to_datetime(df["Date"])
    df = df.sort_values("Date").reset_index(drop=True)
    missing_days = int(df["EUR_to_USD"].isna().sum())
    df["EUR_to_USD"] = df["EUR_to_USD"].ffill().bfill()
    df["tx_date"] = df["Date"].dt.strftime("%Y-%m-%d")
    return df[["tx_date", "EUR_to_USD"]], missing_days

def parse_server_logs(log_path: str) -> tuple[pd.DataFrame, float, int]:
    """Parses raw gateway log entries using pre-compiled regular expressions."""
    with open(log_path, "r", encoding="utf-8", errors="ignore") as f:
        lines = f.readlines()

    pattern = re.compile(
        r"\[(?P<timestamp>\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})\]\s+"
        r"(?P<level>INFO|ERROR):\s+Transaction processed\.\s+payload=\{"
        r'"+u"+:"+?(?P<user_id>U-\d+)"+,\s*'
        r'"+item_code"+:"+?(?P<item_code>PRD-\d+)"+,\s*'
        r'"+(?P<val_type>eur_val|failed_val)"+:(?P<amount>\d+(?:\.\d+)?)\}'
    )

    t0 = time.perf_counter()
    parsed = []
    skipped = 0
    for line in lines:
        clean_line = line.strip().strip('"')
        if not clean_line or clean_line.lower() == "raw_server_log":
            continue
        match = pattern.search(clean_line)
        if match:
            parsed.append(match.groupdict())
        else:
            skipped += 1

    elapsed = round(time.perf_counter() - t0, 3)
    df = pd.DataFrame(parsed)
    df["amount"] = df["amount"].astype(float)
    df["tx_date"] = df["timestamp"].str.slice(0, 10)
    return df, elapsed, skipped
