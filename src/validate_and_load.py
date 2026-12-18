import pandas as pd
from sqlalchemy import text

def run_data_quality_assertions(users_df: pd.DataFrame, fx_df: pd.DataFrame, logs_df: pd.DataFrame):
    """Runs automated pre-warehouse schema and integrity checks."""
    assert not users_df["user_id"].isna().any(), "Null user_id found in SQLite users table."
    assert not fx_df["EUR_to_USD"].isna().any(), "Unfilled FX nulls remain after forward-fill."
    assert (logs_df["amount"] >= 0).all(), "Negative transaction amounts detected in logs."
    assert logs_df["user_id"].str.match(r"^U-\d+$").all(), "Malformed user_id format in logs."

def load_to_postgres_and_build_views(engine, users_df: pd.DataFrame, fx_df: pd.DataFrame, logs_df: pd.DataFrame, sql_dir: str):
    """Loads tables into PostgreSQL and executes DDL index and view scripts."""
    users_df.to_sql("users_history", engine, schema="fintech", if_exists="replace", index=False)
    fx_df.to_sql("fx_rates", engine, schema="fintech", if_exists="replace", index=False)
    logs_df.to_sql("parsed_transactions", engine, schema="fintech", if_exists="replace", index=False)

    with open(f"{sql_dir}/01_schema_and_indexes.sql", "r", encoding="utf-8") as f:
        ddl_sql = f.read()
    with open(f"{sql_dir}/02_reconciliation_views.sql", "r", encoding="utf-8") as f:
        view_sql = f.read()

    with engine.begin() as conn:
        conn.execute(text(ddl_sql))
        conn.execute(text(view_sql))
