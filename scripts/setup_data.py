import os
import pandas as pd
import shutil
from pathlib import Path

# Configuration
SOURCE_DISBURSEMENT = r"C:\Users\admin\Downloads\J 25 D.xlsx"
SOURCE_RECEIPT = r"C:\Users\admin\Downloads\MJJA 25 P (1).xlsx"
PROJECT_DIR = r"D:\Projects\DLT_AI"
DATA_DIR = os.path.join(PROJECT_DIR, "data", "landing")

def setup_data():
    print(f"Setting up data in {DATA_DIR}...")
    os.makedirs(DATA_DIR, exist_ok=True)

    # Process Disbursement File
    if os.path.exists(SOURCE_DISBURSEMENT):
        print(f"Reading Disbursement file: {SOURCE_DISBURSEMENT}")
        try:
            df_disb = pd.read_excel(SOURCE_DISBURSEMENT)
            output_disb = os.path.join(DATA_DIR, "disbursements.csv")
            df_disb.to_csv(output_disb, index=False)
            print(f"Converted and saved to: {output_disb}")
        except Exception as e:
            print(f"Error processing disbursement file: {e}")
    else:
        print(f"WARNING: Disbursement file not found at {SOURCE_DISBURSEMENT}")

    # Process Receipt File
    if os.path.exists(SOURCE_RECEIPT):
        print(f"Reading Receipt file: {SOURCE_RECEIPT}")
        try:
            df_rec = pd.read_excel(SOURCE_RECEIPT)
            output_rec = os.path.join(DATA_DIR, "receipts.csv")
            df_rec.to_csv(output_rec, index=False)
            print(f"Converted and saved to: {output_rec}")
        except Exception as e:
            print(f"Error processing receipt file: {e}")
    else:
        print(f"WARNING: Receipt file not found at {SOURCE_RECEIPT}")

if __name__ == "__main__":
    setup_data()
