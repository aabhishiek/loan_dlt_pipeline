import dlt
from pyspark.sql.functions import col

@dlt.table(
    comment="Cleaned and deduplicated disbursement data",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_loan_id", "loan_id IS NOT NULL")
@dlt.expect("positive_amount", "amount > 0")
def disbursements_silver():
    return (
        dlt.read_stream("disbursements_bronze")
        .select(
            col("loan_id"),
            col("amount").cast("double"),
            col("disbursement_date").cast("date"),
            col("ingestion_timestamp")
            # Add other columns as needed
        )
        .dropDuplicates(["loan_id"]) # Assuming one disbursement per loan_id for simplicity, or add transaction_id if applicable
    )

@dlt.table(
    comment="Cleaned and deduplicated receipt data",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_ids", "loan_id IS NOT NULL AND transaction_id IS NOT NULL")
@dlt.expect("positive_amount", "amount > 0")
def receipts_silver():
    return (
        dlt.read_stream("receipts_bronze")
        .select(
            col("loan_id"),
            col("transaction_id"),
            col("amount").cast("double"),
            col("transaction_date").cast("date"),
            col("ingestion_timestamp")
        )
        .dropDuplicates(["loan_id", "transaction_id"])
    )
