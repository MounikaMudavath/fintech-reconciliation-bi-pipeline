# Multi-Currency FinTech Reconciliation & BI Pipeline

End-to-end data engineering and business intelligence pipeline reconciling **100,000 multi-currency server logs**, **SQLite slowly changing user statuses**, and **365 daily EUR/USD FX rates** in **PostgreSQL** and **Power BI**.

## Architecture
1. **Extract & Parse (`src/extract_and_parse.py`):** Extracts user status history from SQLite, forward-fills 104 weekend FX nulls, and parses 100,000 unstructured log lines in **0.24s** using pre-compiled Regex.
2. **Validate & Warehouse (`src/validate_and_load.py`, `sql/`):** Executes automated data-quality assertions, loads tables into PostgreSQL (`fintech` schema) with B-tree indexes, and builds `fintech.vw_reconciliation_bi` using `ROW_NUMBER()` deduplication.
3. **BI Reporting (`Power BI`):** Connects directly to `fintech.vw_reconciliation_bi` with DAX measures tracking Clean Ledger Match Rate (`53.90%`), Valid USD Revenue (`$148.27M`), Non-Active Account Exposure (`$112.97M`), and Failed Log Loss (`$13.90M`).

## How to Run
```bash
pip install pandas numpy sqlalchemy psycopg2-binary
python src/run_pipeline.py
```
