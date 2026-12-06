"""
Steerplan - Microsoft Fabric Bronze Layer Ingestion

Maintainer: Oluwasegun Lawal

Purpose:
Extract structured Open Banking data from PostgreSQL
into Microsoft Fabric Lakehouse using PySpark JDBC.

Architecture:
    PostgreSQL
        -> PySpark JDBC
        -> Microsoft Fabric Notebook
        -> Bronze Delta Tables

This is a non-production technical demonstration
using synthetic financial data.

No production credentials, customer information
or confidential infrastructure details are included.

Execution environment:
Microsoft Fabric PySpark Notebook with an attached
demonstration Lakehouse.
"""

import os
import logging

from datetime import datetime, timezone
from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ==================================================
# 1. Logging Configuration
# ==================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


# ==================================================
# 2. Spark Session
# ==================================================

spark = SparkSession.builder.getOrCreate()

spark.conf.set(
    "spark.sql.session.timeZone",
    "UTC"
)


# ==================================================
# 3. PostgreSQL Connection Configuration
# ==================================================

# Configure these values securely in the execution
# environment before running the notebook.
# In Fabric, credentials can alternatively be
# retrieved from an authorised Azure Key Vault.

DB_HOST = os.environ["DB_HOST"]

DB_PORT = os.getenv("DB_PORT", "5432")

DB_NAME = os.getenv(
    "DB_NAME",
    "steerplan_demo"
)

DB_USER = os.environ["DB_USER"]

DB_PASSWORD = os.environ["DB_PASSWORD"]

DB_SCHEMA = "public"

JDBC_URL = (
    f"jdbc:postgresql://"
    f"{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

JDBC_PROPERTIES = {
    "user": DB_USER,
    "password": DB_PASSWORD,
    "driver": "org.postgresql.Driver",
    "sslmode": "verify-full",
    "fetchsize": "1000"
}


# ==================================================
# 4. Source-to-Target Table Mapping
# ==================================================

TABLE_MAPPING = {
    "accounts": "bronze_accounts",
    "transactions": "bronze_transactions",
    "balances": "bronze_balances"
}


# ==================================================
# 5. Ingestion Metadata
# ==================================================

BATCH_ID = str(uuid4())

INGESTION_TIMESTAMP = datetime.now(
    timezone.utc
)

SOURCE_SYSTEM = "PostgreSQL"

DATA_CLASSIFICATION = "SYNTHETIC"


# ==================================================
# 6. Extract Data from PostgreSQL
# ==================================================

def extract_postgresql_table(table_name):
    """
    Extract a relational PostgreSQL table using
    the Spark JDBC connector.
    """

    if table_name not in TABLE_MAPPING:

        raise ValueError(
            f"Unsupported source table: {table_name}"
        )

    source_table = (
        f"{DB_SCHEMA}.{table_name}"
    )

    logger.info(
        "Extracting source table: %s",
        source_table
    )

    dataframe = (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", source_table)
        .options(**JDBC_PROPERTIES)
        .load()
    )

    return dataframe


# ==================================================
# 7. Add Bronze Ingestion Metadata
# ==================================================

def add_ingestion_metadata(dataframe):
    """
    Preserve source columns and append metadata
    for traceability and audit purposes.
    """

    return (
        dataframe

        .withColumn(
            "_ingestion_timestamp",
            F.lit(INGESTION_TIMESTAMP)
            .cast("timestamp")
        )

        .withColumn(
            "_batch_id",
            F.lit(BATCH_ID)
        )

        .withColumn(
            "_source_system",
            F.lit(SOURCE_SYSTEM)
        )

        .withColumn(
            "_data_classification",
            F.lit(DATA_CLASSIFICATION)
        )
    )


# ==================================================
# 8. Write Bronze Delta Tables
# ==================================================

def write_bronze_table(dataframe, target_table):
    """
    Persist source-aligned records as Delta tables
    in the attached Microsoft Fabric Lakehouse.

    This demonstration uses a full-refresh strategy.
    Overwrite replaces the previous Bronze snapshot.

    Production ingestion strategies may use
    incremental loading or historical append logic.
    """

    logger.info(
        "Writing Bronze table: %s",
        target_table
    )

    (
        dataframe.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    logger.info(
        "Successfully written: %s",
        target_table
    )


# ==================================================
# 9. Validate Bronze Ingestion
# ==================================================

def validate_ingestion(
    source_count,
    target_table
):
    """
    Compare extracted record counts with the
    corresponding Bronze Delta table.
    """

    target_count = (
        spark.table(target_table).count()
    )

    if source_count != target_count:

        raise ValueError(
            f"Record count mismatch for {target_table}. "
            f"Source: {source_count}, "
            f"Target: {target_count}"
        )

    logger.info(
        "Validation passed | Table: %s | Records: %s",
        target_table,
        target_count
    )

    return target_count


# ==================================================
# 10. Process Individual Source Tables
# ==================================================

def ingest_table(source_table, target_table):
    """
    Execute extraction, metadata enrichment,
    Delta loading and record count validation.
    """

    source_df = extract_postgresql_table(
        source_table
    ).cache()

    try:

        source_count = source_df.count()

        if source_count == 0:

            raise ValueError(
                f"Source table {source_table} is empty. "
                "Bronze overwrite cancelled."
            )

        bronze_df = add_ingestion_metadata(
            source_df
        )

        write_bronze_table(
            bronze_df,
            target_table
        )

        target_count = validate_ingestion(
            source_count,
            target_table
        )

        return {
            "source_table": source_table,
            "target_table": target_table,
            "source_count": source_count,
            "target_count": target_count,
            "status": "SUCCESS"
        }

    finally:

        source_df.unpersist()


# ==================================================
# 11. End-to-End Bronze Ingestion Pipeline
# ==================================================

def run_bronze_ingestion():
    """
    Ingest all Open Banking relational tables
    into the Microsoft Fabric Bronze layer.
    """

    logger.info(
        "Starting Steerplan Bronze ingestion"
    )

    logger.info(
        "Ingestion batch ID: %s",
        BATCH_ID
    )

    ingestion_results = []

    try:

        for source_table, target_table in (
            TABLE_MAPPING.items()
        ):

            result = ingest_table(
                source_table,
                target_table
            )

            ingestion_results.append(result)

        logger.info(
            "Bronze ingestion completed successfully"
        )

    except Exception:

        logger.exception(
            "Bronze ingestion pipeline failed"
        )

        raise

    finally:

        for result in ingestion_results:

            logger.info(
                "Source: %s | Target: %s | "
                "Source records: %s | "
                "Target records: %s | Status: %s",
                result["source_table"],
                result["target_table"],
                result["source_count"],
                result["target_count"],
                result["status"]
            )

    return ingestion_results


# ==================================================
# 12. Execute Bronze Ingestion
# ==================================================

if __name__ == "__main__":

    ingestion_results = run_bronze_ingestion()

    results_df = spark.createDataFrame(
        ingestion_results
    )

    results_df.show(truncate=False)
