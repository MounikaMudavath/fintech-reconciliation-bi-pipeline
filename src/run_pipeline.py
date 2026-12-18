import os
import sys
import pandas as pd

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(os.path.dirname(BASE_DIR))

from db_config import get_engine, init_schema
from extract_and_parse import extract_sqlite_users, extract_and_clean_fx, parse_server_logs
from validate_and_load import run_data_quality_assertions, load_to_postgres_and_build_views

if __name__ == "__main__":
    data_dir = os.path.join(BASE_DIR, "data")
    sql_dir = os.path.join(BASE_DIR, "sql")
    out_dir = os.path.join(BASE_DIR, "output")
    os.makedirs(out_dir, exist_ok=True)

    users_df = extract_sqlite_users(os.path.join(data_dir, "users.db"))
    fx_df, filled_days = extract_and_clean_fx(os.path.join(data_dir, "eur_to_usd.csv"))
    logs_df, parse_sec, skipped = parse_server_logs(os.path.join(data_dir, "Raw_Server_Log.csv"))

    run_data_quality_assertions(users_df, fx_df, logs_df)

    engine = get_engine()
    init_schema(engine, "fintech")
    load_to_postgres_and_build_views(engine, users_df, fx_df, logs_df, sql_dir)

    recon_df = pd.read_sql("SELECT * FROM fintech.vw_reconciliation_bi;", engine)
    recon_df.to_csv(os.path.join(out_dir, "reconciled_transactions_bi.csv"), index=False)

    summary = (
        recon_df.groupby("reconciliation_status", as_index=False)
        .agg(tx_count=("user_id", "count"), total_eur=("eur_amount", "sum"), total_usd=("usd_amount", "sum"))
        .sort_values("tx_count", ascending=False)
    )
    summary["share_pct"] = (summary["tx_count"] / len(recon_df) * 100).round(2)
    summary["total_eur"] = summary["total_eur"].round(2)
    summary["total_usd"] = summary["total_usd"].round(2)
    summary.to_csv(os.path.join(out_dir, "reconciliation_summary.csv"), index=False)

    print(f"Pipeline completed in {parse_sec}s log parse | {filled_days} FX weekend nulls filled:")
    print(summary.to_string(index=False))
