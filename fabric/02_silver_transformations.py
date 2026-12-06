"""
Steerplan - Microsoft Fabric Silver Layer Transformations

Maintainer: Oluwasegun Lawal

Purpose:
Transform source-aligned Open Banking data into
validated, standardised and enriched financial datasets.

Architecture:
    Bronze Delta Tables
        -> PySpark Transformations
        -> Data Quality Validation
        -> Silver Delta Tables
        -> Gold Financial Intelligence

This is a non-production technical demonstration
using synthetic financial data and illustrative
transaction classification rules.
"""

import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


# ==================================================
# 1. Logging and Spark Configuration
# ==================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

spark = SparkSession.builder.getOrCreate()

spark.conf.set(
    "spark.sql.session.timeZone",
    "UTC"
)

MONEY_TYPE = DecimalType(18, 2)


# ==================================================
# 2. Read Bronze Delta Tables
# ==================================================

def read_bronze_tables():

    accounts = spark.table("bronze_accounts")

    transactions = spark.table("bronze_transactions")

    balances = spark.table("bronze_balances")

    return accounts, transactions, balances


# ==================================================
# 3. Data Quality Validation
# ==================================================

def validate_not_null(dataframe, columns, table_name):

    for column in columns:

        invalid_count = dataframe.filter(
            F.col(column).isNull()
        ).count()

        if invalid_count > 0:

            raise ValueError(
                f"{table_name}: {invalid_count} "
                f"null values found in {column}"
            )


def validate_unique(dataframe, keys, table_name):

    duplicates = (
        dataframe
        .groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicates > 0:

        raise ValueError(
            f"{table_name}: {duplicates} "
            "duplicate key groups detected"
        )


def validate_account_references(
    dataframe,
    accounts,
    table_name
):

    orphan_records = (
        dataframe
        .join(
            accounts.select("account_id"),
            on="account_id",
            how="left_anti"
        )
        .count()
    )

    if orphan_records > 0:

        raise ValueError(
            f"{table_name}: {orphan_records} "
            "invalid account references"
        )


def validate_currency(dataframe, table_name):

    invalid_count = dataframe.filter(
        F.col("currency").isNull()
        | (F.col("currency") != "GBP")
    ).count()

    if invalid_count > 0:

        raise ValueError(
            f"{table_name}: unsupported currency"
        )


def validate_batch_consistency(*dataframes):

    batch_ids = set()

    for dataframe in dataframes:

        batches = (
            dataframe
            .select("_batch_id")
            .distinct()
            .collect()
        )

        if len(batches) != 1:

            raise ValueError(
                "Expected one Bronze batch per table"
            )

        batch_id = batches[0]["_batch_id"]

        if batch_id is None:

            raise ValueError("Missing Bronze batch ID")

        batch_ids.add(batch_id)

    if len(batch_ids) != 1:

        raise ValueError(
            "Bronze tables contain inconsistent batches"
        )


# ==================================================
# 4. Transform Account Data
# ==================================================

def transform_accounts(accounts):

    silver_accounts = (
        accounts

        .withColumn(
            "account_id",
            F.trim(F.col("account_id"))
        )

        .withColumn(
            "institution_id",
            F.trim(F.col("institution_id"))
        )

        .withColumn(
            "account_type",
            F.upper(F.trim(F.col("account_type")))
        )

        .withColumn(
            "currency",
            F.upper(F.trim(F.col("currency")))
        )

        .withColumn(
            "_transformation_timestamp",
            F.current_timestamp()
        )
    )

    validate_not_null(
        silver_accounts,
        [
            "account_id",
            "institution_id",
            "account_type",
            "currency"
        ],
        "silver_accounts"
    )

    validate_unique(
        silver_accounts,
        ["account_id"],
        "silver_accounts"
    )

    validate_currency(
        silver_accounts,
        "silver_accounts"
    )

    return silver_accounts


# ==================================================
# 5. Transaction Categorisation
# ==================================================

def categorise_transactions(transactions):

    description = F.lower(F.col("description"))

    category = (

        F.when(
            description.rlike(
                "transfer to savings|"
                "transfer from current account"
            ),
            "Internal Transfer"
        )

        .when(
            (F.col("amount") > 0)
            & description.rlike("salary|payroll"),
            "Salary"
        )

        .when(
            F.col("amount") > 0,
            "Other Credit"
        )

        .when(
            description.rlike("rent|mortgage"),
            "Housing"
        )

        .when(
            description.rlike("council tax"),
            "Council Tax"
        )

        .when(
            description.rlike(
                "electricity|water bill|gas bill|"
                "internet subscription|mobile phone"
            ),
            "Utilities"
        )

        .when(
            description.rlike(
                "netflix|spotify|gym membership"
            ),
            "Subscriptions"
        )

        .when(
            description.rlike(
                "tesco|sainsburys|supermarket|aldi|lidl"
            ),
            "Groceries"
        )

        .when(
            description.rlike(
                "transport|uber|train|bus"
            ),
            "Transport"
        )

        .when(
            description.rlike(
                "restaurant|coffee shop|takeaway"
            ),
            "Food and Dining"
        )

        .when(
            description.rlike("amazon"),
            "Shopping"
        )

        .when(
            description.rlike("boots|pharmacy"),
            "Health and Personal Care"
        )

        .otherwise("Other")
    )

    return transactions.withColumn(
        "spending_category",
        category
    )


# ==================================================
# 6. Classify Financial Transaction Types
# ==================================================

def classify_transaction_types(transactions):

    return (

        transactions

        .withColumn(
            "transaction_type",

            F.when(
                F.col("spending_category")
                == "Internal Transfer",
                "TRANSFER"
            )

            .when(
                F.col("spending_category") == "Salary",
                "INCOME"
            )

            .when(
                F.col("amount") > 0,
                "OTHER_CREDIT"
            )

            .when(
                F.col("amount") < 0,
                "EXPENSE"
            )

            .otherwise("NEUTRAL")
        )

        .withColumn(
            "income_amount",

            F.when(
                F.col("transaction_type") == "INCOME",
                F.col("amount")
            )

            .otherwise(F.lit(0))
            .cast(MONEY_TYPE)
        )

        .withColumn(
            "expense_amount",

            F.when(
                F.col("transaction_type") == "EXPENSE",
                F.abs(F.col("amount"))
            )

            .otherwise(F.lit(0))
            .cast(MONEY_TYPE)
        )

        .withColumn(
            "other_credit_amount",

            F.when(
                F.col("transaction_type")
                == "OTHER_CREDIT",
                F.col("amount")
            )

            .otherwise(F.lit(0))
            .cast(MONEY_TYPE)
        )

        .withColumn(
            "is_internal_transfer",

            F.col("transaction_type") == "TRANSFER"
        )
    )


# ==================================================
# 7. Transform Financial Transactions
# ==================================================

def transform_transactions(transactions, accounts):

    silver_transactions = (

        transactions

        .withColumn(
            "transaction_id",
            F.trim(F.col("transaction_id"))
        )

        .withColumn(
            "account_id",
            F.trim(F.col("account_id"))
        )

        .withColumn(
            "transaction_date",
            F.to_date(F.col("transaction_date"))
        )

        .withColumn(
            "description",
            F.trim(F.col("description"))
        )

        .withColumn(
            "amount",
            F.col("amount").cast(MONEY_TYPE)
        )

        .withColumn(
            "currency",
            F.upper(F.trim(F.col("currency")))
        )

        .withColumn(
            "transaction_year",
            F.year(F.col("transaction_date"))
        )

        .withColumn(
            "transaction_month",
            F.month(F.col("transaction_date"))
        )

        .withColumn(
            "month_start",
            F.trunc(
                F.col("transaction_date"),
                "month"
            )
        )

        .withColumn(
            "_transformation_timestamp",
            F.current_timestamp()
        )
    )

    # Validate core transaction fields

    validate_not_null(
        silver_transactions,
        [
            "transaction_id",
            "account_id",
            "transaction_date",
            "description",
            "amount",
            "currency"
        ],
        "silver_transactions"
    )

    validate_unique(
        silver_transactions,
        ["account_id", "transaction_id"],
        "silver_transactions"
    )

    validate_account_references(
        silver_transactions,
        accounts,
        "silver_transactions"
    )

    validate_currency(
        silver_transactions,
        "silver_transactions"
    )

    # Apply financial classification rules

    silver_transactions = categorise_transactions(
        silver_transactions
    )

    silver_transactions = classify_transaction_types(
        silver_transactions
    )

    # Enrich transactions with account information

    account_lookup = accounts.select(
        "account_id",
        "institution_id",
        "account_type"
    )

    silver_transactions = (
        silver_transactions
        .join(
            account_lookup,
            on="account_id",
            how="left"
        )
    )

    return silver_transactions


# ==================================================
# 8. Transform Account Balance Data
# ==================================================

def transform_balances(balances, accounts):

    silver_balances = (

        balances

        .withColumn(
            "account_id",
            F.trim(F.col("account_id"))
        )

        .withColumn(
            "balance_type",
            F.upper(F.trim(F.col("balance_type")))
        )

        .withColumn(
            "balance_amount",
            F.col("balance_amount").cast(MONEY_TYPE)
        )

        .withColumn(
            "currency",
            F.upper(F.trim(F.col("currency")))
        )

        .withColumn(
            "balance_timestamp",
            F.to_timestamp(F.col("balance_timestamp"))
        )

        .withColumn(
            "balance_date",
            F.to_date(F.col("balance_timestamp"))
        )

        .withColumn(
            "_transformation_timestamp",
            F.current_timestamp()
        )
    )

    validate_not_null(
        silver_balances,
        [
            "account_id",
            "balance_type",
            "balance_amount",
            "balance_timestamp",
            "currency"
        ],
        "silver_balances"
    )

    validate_unique(
        silver_balances,
        [
            "account_id",
            "balance_type",
            "balance_timestamp"
        ],
        "silver_balances"
    )

    validate_account_references(
        silver_balances,
        accounts,
        "silver_balances"
    )

    validate_currency(
        silver_balances,
        "silver_balances"
    )

    return silver_balances


# ==================================================
# 9. Write Silver Delta Tables
# ==================================================

def write_silver_table(dataframe, table_name):

    source_count = dataframe.count()

    if source_count == 0:

        raise ValueError(
            f"{table_name}: empty dataset. "
            "Overwrite cancelled."
        )

    (
        dataframe.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(table_name)
    )

    target_count = spark.table(table_name).count()

    if source_count != target_count:

        raise ValueError(
            f"Record count mismatch: {table_name}"
        )

    logger.info(
        "Successfully written %s | Records: %s",
        table_name,
        target_count
    )

    return target_count


# ==================================================
# 10. Execute Silver Transformation Pipeline
# ==================================================

def run_silver_transformations():

    logger.info(
        "Starting Steerplan Silver transformations"
    )

    try:

        accounts, transactions, balances = (
            read_bronze_tables()
        )

        validate_batch_consistency(
            accounts,
            transactions,
            balances
        )

        silver_accounts = transform_accounts(
            accounts
        )

        silver_transactions = transform_transactions(
            transactions,
            silver_accounts
        )

        silver_balances = transform_balances(
            balances,
            silver_accounts
        )

        # Validate that enrichment preserves row count

        if (
            transactions.count()
            != silver_transactions.count()
        ):

            raise ValueError(
                "Transaction count changed during enrichment"
            )

        # Persist validated Silver datasets

        results = {
            "silver_accounts": write_silver_table(
                silver_accounts,
                "silver_accounts"
            ),

            "silver_transactions": write_silver_table(
                silver_transactions,
                "silver_transactions"
            ),

            "silver_balances": write_silver_table(
                silver_balances,
                "silver_balances"
            )
        }

        logger.info(
            "Silver transformations completed successfully"
        )

        for table_name, record_count in results.items():

            logger.info(
                "%s | Records: %s",
                table_name,
                record_count
            )

        return results

    except Exception:

        logger.exception(
            "Silver transformation pipeline failed"
        )

        raise


# ==================================================
# 11. Pipeline Entry Point
# ==================================================

if __name__ == "__main__":

    results = run_silver_transformations()

    spark.table("silver_transactions").select(
        "transaction_id",
        "transaction_date",
        "description",
        "amount",
        "spending_category",
        "transaction_type",
        "income_amount",
        "expense_amount"
    ).show(20, truncate=False)
