# Loan Processing Delta Live Tables (DLT) Pipeline

This project contains a Delta Live Tables (DLT) pipeline designed to process Loan Disbursements and Receipts, moving data from Bronze (Raw) to Silver (Clean) to Gold (Aggregated & Calculated).

## Project Structure

```
D:\Projects\DLT_AI\
├── app\
│   ├── bronze.py       # Bronze Layer: Auto Loader ingestion
│   ├── silver.py       # Silver Layer: Schema, Dedupe, Quality Checks
│   └── gold.py         # Gold Layer: Interest/Principal Logic, Aging Buckets
├── config\
│   └── pipeline_config.json # Example DLT Configuration
├── data\               # Local data directory (created by setup script)
└── scripts\
    ├── setup_data.py   # Script to convert Excel to CSV
    └── requirements.txt
```

## Setup & Deployment

### 1. Prepare Local Data
The source data is in Excel format. Use the provided script to convert them to CSV and place them in the project `data/landing` folder.

1.  Open a terminal in `D:\Projects\DLT_AI`.
2.  Install dependencies:
    ```bash
    pip install -r scripts/requirements.txt
    ```
3.  Run the setup script:
    ```bash
    python scripts/setup_data.py
    ```
    This reads `J 25 D.xlsx` and `MJJA 25 P (1).xlsx` from your Downloads folder and saves `disbursements.csv` and `receipts.csv` to `D:\Projects\DLT_AI\data\landing`.

### 2. Upload Data to Databricks
DLT requires data to be accessible via DBFS or Cloud Storage (S3/ADLS).
1.  Upload the generated `disbursements.csv` and `receipts.csv` to a location in DBFS (e.g., `/FileStore/tables/dlt_landing/`).
2.  Update the `pipeline.landing_path_*` settings in `config/pipeline_config.json` (or in the DLT UI Settings) to point to this DBFS path.

### 3. Deploy Pipeline Code
1.  Upload the `app/` directory to your Databricks Workspace (Repos or Workspace files).
2.  Create a new DLT Pipeline.
3.  Point the "Source Code" to the uploaded python files (`bronze.py`, `silver.py`, `gold.py`).
4.  Configure the "Target" database (e.g., `loan_analytics`).
5.  Add the configuration key-values for data paths if dynamic.

## Logic Overview

### Bronze Layer
- **Ingestion**: Uses Auto Loader (`cloudFiles`) to ingest CSV files.
- **Metadata**: Adds `ingestion_timestamp` and `source_file`.

### Silver Layer
- **Quality**: Enforces non-null IDs and positive amounts using `@dlt.expect`.
- **Deduplication**: Removes duplicates based on `loan_id` (Disbursements) and `loan_id + transaction_id` (Receipts).

### Gold Layer
- **Logic**: 
    - Consolidates Disbursements and Receipts into a single ledger.
    - Uses `applyInPandas` (Pandas UDF) to calculate running balances.
    - **Allocation Rule**: Payments reduce Interest first, then Principal.
    - **Calculations**: Computes `interest_accrued` (daily 5% example), `principal_paid`, `interest_paid`, `remaining_principal`.
- **Aging**: Calculates loan aging buckets (`0-30`, `31-45`, `...`) based on days since the last activity.
