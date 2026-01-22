import dlt
from pyspark.sql.functions import current_timestamp, input_file_name

# Configuration for data paths (can be overridden in pipeline settings)
# Default assumes a relative path or a mounted path
LANDING_PATH_DISBURSEMENT = spark.conf.get("pipeline.landing_path_disbursement", "/mnt/datalake/data/landing/disbursements.csv")
LANDING_PATH_RECEIPT = spark.conf.get("pipeline.landing_path_receipt", "/mnt/datalake/data/landing/receipts.csv")

@dlt.table(
    comment="Raw disbursement data ingested from CSV",
    table_properties={"quality": "bronze"}
)
def disbursements_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .load(LANDING_PATH_DISBURSEMENT) # In reality, Autoloader expects a directory, not a file usually, but valid for single file too if globbed
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file", input_file_name())
    )

@dlt.table(
    comment="Raw receipt data ingested from CSV",
    table_properties={"quality": "bronze"}
)
def receipts_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .load(LANDING_PATH_RECEIPT)
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file", input_file_name())
    )
