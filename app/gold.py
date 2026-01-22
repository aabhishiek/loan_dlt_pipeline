import dlt
from pyspark.sql.functions import col, lit, current_date, datediff, sum as _sum, when, pandas_udf, PandasUDFType
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, DateType, IntegerType
import pandas as pd
import numpy as np

# Schema for the output of the detailed calculation
output_schema = StructType([
    StructField("loan_id", StringType()),
    StructField("date", DateType()),
    StructField("transaction_type", StringType()),
    StructField("transaction_amount", DoubleType()),
    StructField("interest_accrued", DoubleType()),
    StructField("principal_paid", DoubleType()),
    StructField("interest_paid", DoubleType()),
    StructField("remaining_principal", DoubleType()),
    StructField("remaining_interest", DoubleType())
])

def calculate_loan_state_pd(pdf):
    # Sort by date
    pdf = pdf.sort_values("date")
    
    # Constants (Assumed or fetch from cols)
    INTEREST_RATE_DAILY = 0.05 / 365.0 # Example: 5% annual
    
    records = []
    
    remaining_principal = 0.0
    remaining_interest = 0.0
    last_date = None
    
    # Initialize from disbursement if present
    # We expect the input df to contain both disbursement (positive principal increase) 
    # and receipts (positive payment) marked by type
    
    for index, row in pdf.iterrows():
        curr_date = row['date']
        amt = row['amount']
        txn_type = row['type']
        
        # Calculate accrual since last date
        interest_accrued_today = 0.0
        if last_date is not None and remaining_principal > 0:
            days = (curr_date - last_date).days
            if days > 0:
                interest_accrued_today = remaining_principal * INTEREST_RATE_DAILY * days
        
        remaining_interest += interest_accrued_today
        
        principal_paid = 0.0
        interest_paid = 0.0
        
        if txn_type == 'DISBURSEMENT':
            remaining_principal += amt
        elif txn_type == 'RECEIPT':
            # Payment allocation logic: Interest first, then Principal
            payment = amt
            
            # Pay off interest
            to_interest = min(payment, remaining_interest)
            remaining_interest -= to_interest
            interest_paid = to_interest
            payment -= to_interest
            
            # Pay off principal
            to_principal = min(payment, remaining_principal)
            remaining_principal -= to_principal
            principal_paid = to_principal
        
        last_date = curr_date
        
        records.append({
            "loan_id": row['loan_id'],
            "date": curr_date,
            "transaction_type": txn_type,
            "transaction_amount": amt,
            "interest_accrued": interest_accrued_today,
            "principal_paid": principal_paid,
            "interest_paid": interest_paid,
            "remaining_principal": remaining_principal,
            "remaining_interest": remaining_interest
        })
        
    return pd.DataFrame(records)

@dlt.table(
    comment="Consolidated transaction history for calculation",
    temporary=True
)
def loan_history_union():
    # Union Disbursements and Receipts into a single timeline
    disb = dlt.read("disbursements_silver").select(
        col("loan_id"),
        col("disbursement_date").alias("date"),
        col("amount"),
        lit("DISBURSEMENT").alias("type")
    )
    
    rec = dlt.read("receipts_silver").select(
        col("loan_id"),
        col("transaction_date").alias("date"),
        col("amount"),
        lit("RECEIPT").alias("type")
    )
    
    return disb.unionByName(rec)

@dlt.table(
    comment="Detailed loan amortization schedule and payment allocation"
)
def loan_details_calculated():
    # Apply the Pandas UDF to calculate state per loan
    history = dlt.read("loan_history_union")
    
    return history.groupBy("loan_id").applyInPandas(
        calculate_loan_state_pd, 
        schema=output_schema
    )

@dlt.table(
    comment="Loan level summary with aging buckets"
)
def loan_summary_gold():
    details = dlt.read("loan_details_calculated")
    
    # Get the latest state per loan
    # In a real scenario, we might want 'snapshot as of today'
    # Here we take the last record for each loan
    
    # We can perform aggregation
    agg = details.groupBy("loan_id").agg(
        _sum("principal_paid").alias("total_principal_paid"),
        _sum("interest_paid").alias("total_interest_paid"),
        # For remaining balance, we want the state after the last transaction
        # BUT standard aggregation simple 'last' is not always available without ordering.
        # So we use a window or logic. 
        # Easier: The Pandas UDF returns 'remaining_*' on every row. We want the row with max date.
    )
    
    # To get the final state, we can rank by date desc
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number, col
    
    w = Window.partitionBy("loan_id").orderBy(col("date").desc())
    
    latest_state = details.withColumn("rn", row_number().over(w)).filter(col("rn") == 1)
    
    # Calculate Aging Buckets (Days since last payment or just generic aging?)
    # Requirement: "Loan aging buckets: 0–30, 31–45, 46–60, 61–90"
    # Usually this means "Days Past Due". Since we don't have a specific 'Due Date' schedule in the simplified inputs,
    # I will calculate "Days since Disbursement" or "Days since Last Activity" as a proxy, 
    # or assume the input CSV has "due_date". I'll stick to 'Days Valid' for now.
    
    return latest_state.select(
        col("loan_id"),
        col("remaining_principal"),
        col("remaining_interest"),
        col("date").alias("last_activity_date"),
        datediff(current_date(), col("date")).alias("days_inactive"),
        when(datediff(current_date(), col("date")).between(0, 30), "0-30")
        .when(datediff(current_date(), col("date")).between(31, 45), "31-45")
        .when(datediff(current_date(), col("date")).between(46, 60), "46-60")
        .when(datediff(current_date(), col("date")).between(61, 90), "61-90")
        .otherwise("90+").alias("aging_bucket")
    )
