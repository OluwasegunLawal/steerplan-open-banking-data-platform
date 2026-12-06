"""
Steerplan - End-to-End Data Quality Validation

Maintainer: Oluwasegun Lawal

Purpose:
Validate financial data quality across the Bronze,
Silver, Gold and AI financial context layers.

Validation dimensions:
    - Completeness
    - Uniqueness
    - Referential integrity
    - Financial accuracy
    - Batch consistency
    - Data traceability
    - AI context reconciliation

This is an AI-assisted, non-production demonstration
using synthetic financial data.

No real customer information or confidential
production source code is used.
"""

import json
import logging
import uuid

from decimal import Decimal
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ==================================================
# 1. Spark and Logging Configuration
# ==================================================

spark = SparkSession.builder.getOrCreate()

spark.conf.set("spark.sql.session.timeZone", "UTC")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

RUN_ID = str(uuid.uuid4())

RUN_TIMESTAMP = datetime.now(timezone.utc)

DQ_RESULTS = []


# ==================================================
# 2. Source Table Configuration
# ==================================================

BRONZE_TABLES = {
    "accounts": "bronze_accounts",
    "transactions": "bronze_transactions",
    "balances": "bronze_balances"
}

SILVER_TABLES = {
    "accounts": "silver_accounts",
    "transactions": "silver_transactions",
    "balances": "silver_balances"
}

GOLD_TABLES = {
    "summary": "gold_financial_summary",
    "spending": "gold_monthly_spending",
    "finances": "gold_income_vs_expenditure",
    "recurring": "gold_recurring_payments",
    "upcoming": "gold_upcoming_expenses",
    "ai_context": "gold_ai_financial_context"
}

AUDIT_TABLE = "dq_validation_results"


# ==================================================
# 3. Record Validation Results
# ==================================================

def record_result(
    layer,
    table_name,
    check_name,
    dimension,
    failed_records,
    severity="ERROR",
    details=""
):

    status = (
        "PASS"
        if failed_records == 0
        else "FAIL"
    )

    DQ_RESULTS.append(
        (
            RUN_ID,
            RUN_TIMESTAMP,
            layer,
            table_name,
            check_name,
            dimension,
            int(failed_records),
            status,
            severity,
            details
        )
    )

    logger.info(
        "%s | %s | %s | Failed: %s",
        layer,
        check_name,
        status,
        failed_records
    )


# ==================================================
# 4. Table Availability Validation
# ==================================================

def read_table(layer, table_name):

    exists = spark.catalog.tableExists(
        table_name
    )

    record_result(
        layer,
        table_name,
        "table_exists",
        "Availability",
        0 if exists else 1
    )

    if not exists:
        return None

    return spark.table(table_name)


# ==================================================
# 5. Required Column Validation
# ==================================================

def check_required_columns(
    dataframe,
    layer,
    table_name,
    required_columns
):

    missing = [
        column
        for column in required_columns
        if column not in dataframe.columns
    ]

    record_result(
        layer,
        table_name,
        "required_columns",
        "Schema",
        len(missing),
        details=", ".join(missing)
    )

    return not missing


# ==================================================
# 6. Completeness Validation
# ==================================================

def check_not_empty(
    dataframe,
    layer,
    table_name
):

    is_empty = dataframe.limit(1).count() == 0

    record_result(
        layer,
        table_name,
        "table_not_empty",
        "Completeness",
        int(is_empty)
    )


def check_null_values(
    dataframe,
    layer,
    table_name,
    columns
):

    if not check_required_columns(
        dataframe,
        layer,
        table_name,
        columns
    ):
        return

    for column in columns:

        failed = (
            dataframe
            .filter(F.col(column).isNull())
            .count()
        )

        record_result(
            layer,
            table_name,
            f"not_null_{column}",
            "Completeness",
            failed
        )


# ==================================================
# 7. Duplicate Detection
# ==================================================

def check_duplicates(
    dataframe,
    layer,
    table_name,
    key_columns
):

    if not check_required_columns(
        dataframe,
        layer,
        table_name,
        key_columns
    ):
        return

    duplicates = (
        dataframe
        .groupBy(*key_columns)
        .count()
        .filter(F.col("count") > 1)
    )

    excess = (
        duplicates
        .select(
            F.sum(
                F.col("count") - 1
            ).alias("excess_records")
        )
        .first()["excess_records"]
    )

    record_result(
        layer,
        table_name,
        "duplicate_business_keys",
        "Uniqueness",
        excess or 0,
        details=", ".join(key_columns)
    )


# ==================================================
# 8. Referential Integrity Validation
# ==================================================

def check_account_relationship(
    child_df,
    accounts_df,
    layer,
    table_name
):

    if "account_id" not in child_df.columns:

        record_result(
            layer,
            table_name,
            "account_id_exists",
            "Schema",
            1
        )

        return

    if "account_id" not in accounts_df.columns:

        record_result(
            layer,
            table_name,
            "parent_account_id_exists",
            "Schema",
            1
        )

        return

    orphan_records = (
        child_df

        .join(
            accounts_df
            .select("account_id")
            .distinct(),

            on="account_id",
            how="left_anti"
        )

        .count()
    )

    record_result(
        layer,
        table_name,
        "valid_account_relationship",
        "Referential Integrity",
        orphan_records
    )


# ==================================================
# 9. Currency Validation
# ==================================================

def check_currency(
    dataframe,
    layer,
    table_name
):

    if not check_required_columns(
        dataframe,
        layer,
        table_name,
        ["currency"]
    ):
        return

    invalid = (
        dataframe

        .filter(
            F.col("currency").isNull()
            |
            (F.col("currency") != "GBP")
        )

        .count()
    )

    record_result(
        layer,
        table_name,
        "valid_demo_currency",
        "Validity",
        invalid
    )


# ==================================================
# 10. Transaction Amount Validation
# ==================================================

def check_transaction_amounts(
    dataframe,
    layer,
    table_name
):

    if not check_required_columns(
        dataframe,
        layer,
        table_name,
        ["amount"]
    ):
        return

    invalid = (
        dataframe

        .filter(
            F.expr(
                "try_cast(amount AS DECIMAL(38, 2))"
            ).isNull()
        )

        .count()
    )

    record_result(
        layer,
        table_name,
        "valid_transaction_amount",
        "Validity",
        invalid
    )


# ==================================================
# 11. Source Batch Consistency
# ==================================================

def check_batch_consistency(
    tables,
    layer,
    batch_column
):

    observed_batches = set()

    for table_name, dataframe in tables.items():

        if dataframe is None:
            continue

        if not check_required_columns(
            dataframe,
            layer,
            table_name,
            [batch_column]
        ):
            continue

        batches = (
            dataframe
            .select(batch_column)
            .distinct()
            .limit(2)
            .collect()
        )

        if not batches:
            continue

        valid = (
            len(batches) == 1
            and batches[0][batch_column] is not None
        )

        record_result(
            layer,
            table_name,
            "single_valid_source_batch",
            "Consistency",
            0 if valid else 1
        )

        if valid:

            observed_batches.add(
                str(batches[0][batch_column])
            )

    record_result(
        layer,
        "layer_batch_consistency",
        "consistent_batch_across_tables",
        "Traceability",
        0 if len(observed_batches) == 1 else 1,
        details=", ".join(sorted(observed_batches))
    )

    if len(observed_batches) == 1:
        return next(iter(observed_batches))

    return None


# ==================================================
# 12. Validate Bronze and Silver Layers
# ==================================================

def validate_relational_layer(
    layer,
    table_mapping
):

    tables = {
        name: read_table(layer, table_name)
        for name, table_name
        in table_mapping.items()
    }

    required_keys = {
        "accounts": [
            "account_id"
        ],
        "transactions": [
            "account_id",
            "transaction_id"
        ],
        "balances": [
            "account_id",
            "balance_type",
            "balance_timestamp"
        ]
    }

    for name, dataframe in tables.items():

        if dataframe is None:
            continue

        table_name = table_mapping[name]

        check_not_empty(
            dataframe,
            layer,
            table_name
        )

        check_null_values(
            dataframe,
            layer,
            table_name,
            required_keys[name]
        )

        check_duplicates(
            dataframe,
            layer,
            table_name,
            required_keys[name]
        )

        check_currency(
            dataframe,
            layer,
            table_name
        )

    accounts = tables["accounts"]

    transactions = tables["transactions"]

    balances = tables["balances"]

    if accounts is not None:

        if transactions is not None:

            check_account_relationship(
                transactions,
                accounts,
                layer,
                table_mapping["transactions"]
            )

        if balances is not None:

            check_account_relationship(
                balances,
                accounts,
                layer,
                table_mapping["balances"]
            )

    if transactions is not None:

        check_transaction_amounts(
            transactions,
            layer,
            table_mapping["transactions"]
        )

    return tables


# ==================================================
# 13. Bronze-to-Silver Record Reconciliation
# ==================================================

def reconcile_transactions(
    bronze_df,
    silver_df
):

    if bronze_df is None or silver_df is None:
        return

    keys = [
        "account_id",
        "transaction_id"
    ]

    if not all(
        key in bronze_df.columns
        and key in silver_df.columns
        for key in keys
    ):

        record_result(
            "Cross-layer",
            "transactions",
            "reconciliation_keys_exist",
            "Schema",
            1
        )

        return

    bronze_keys = (
        bronze_df.select(*keys).distinct()
    )

    silver_keys = (
        silver_df.select(*keys).distinct()
    )

    missing = (
        bronze_keys

        .join(
            silver_keys,
            keys,
            "left_anti"
        )

        .count()
    )

    unexpected = (
        silver_keys

        .join(
            bronze_keys,
            keys,
            "left_anti"
        )

        .count()
    )

    record_result(
        "Cross-layer",
        "transactions",
        "bronze_to_silver_missing_transactions",
        "Reconciliation",
        missing,
        severity="WARNING",
        details=(
            "Investigate rejected or filtered records."
        )
    )

    record_result(
        "Cross-layer",
        "transactions",
        "unexpected_silver_transactions",
        "Reconciliation",
        unexpected
    )


# ==================================================
# 14. Financial Reconciliation
# ==================================================

def reconcile_gold_spending(
    summary_df,
    spending_df
):

    if summary_df is None or spending_df is None:
        return

    required_summary = [
        "month_start",
        "currency",
        "total_expenditure"
    ]

    required_spending = [
        "month_start",
        "currency",
        "total_spending"
    ]

    summary_valid = check_required_columns(
        summary_df,
        "Gold",
        GOLD_TABLES["summary"],
        required_summary
    )

    spending_valid = check_required_columns(
        spending_df,
        "Gold",
        GOLD_TABLES["spending"],
        required_spending
    )

    if not summary_valid or not spending_valid:
        return

    spending_totals = (
        spending_df

        .groupBy(
            "month_start",
            "currency"
        )

        .agg(
            F.sum("total_spending")
            .alias("category_spending")
        )
    )

    reconciliation = (
        summary_df

        .join(
            spending_totals,
            ["month_start", "currency"],
            "left"
        )

        .withColumn(
            "category_spending",
            F.coalesce(
                F.col("category_spending"),
                F.lit(0)
            )
        )
    )

    failed = (
        reconciliation

        .filter(
            F.col("total_expenditure").isNull()
            |
            (
                F.col("total_expenditure")
                != F.col("category_spending")
            )
        )

        .count()
    )

    record_result(
        "Gold",
        GOLD_TABLES["summary"],
        "spending_category_reconciliation",
        "Financial Accuracy",
        failed
    )


# ==================================================
# 15. Upcoming Expense Reconciliation
# ==================================================

def reconcile_upcoming_expenses(
    summary_df,
    upcoming_df
):

    if summary_df is None or upcoming_df is None:
        return

    summary_columns = [
        "summary_as_of_date",
        "currency",
        "upcoming_30_day_expenses",
        "upcoming_payment_count"
    ]

    upcoming_columns = [
        "forecast_as_of_date",
        "currency",
        "days_until_payment",
        "estimated_payment_amount"
    ]

    summary_valid = check_required_columns(
        summary_df,
        "Gold",
        GOLD_TABLES["summary"],
        summary_columns
    )

    upcoming_valid = check_required_columns(
        upcoming_df,
        "Gold",
        GOLD_TABLES["upcoming"],
        upcoming_columns
    )

    if not summary_valid or not upcoming_valid:
        return

    invalid = (
        upcoming_df

        .filter(
            F.col("days_until_payment").isNull()
            |
            ~F.col("days_until_payment")
            .between(1, 30)
            |
            F.col("estimated_payment_amount").isNull()
            |
            (F.col("estimated_payment_amount") <= 0)
        )

        .count()
    )

    record_result(
        "Gold",
        GOLD_TABLES["upcoming"],
        "valid_forecast_values",
        "Validity",
        invalid
    )

    totals = (
        upcoming_df

        .filter(
            F.col("days_until_payment")
            .between(1, 30)
        )

        .groupBy(
            "forecast_as_of_date",
            "currency"
        )

        .agg(
            F.sum("estimated_payment_amount")
            .alias("calculated_expenses"),

            F.count("*")
            .alias("calculated_count")
        )

        .withColumnRenamed(
            "forecast_as_of_date",
            "summary_as_of_date"
        )
    )

    comparison = (
        summary_df

        .join(
            totals,
            ["summary_as_of_date", "currency"],
            "left"
        )
    )

    failed = (
        comparison

        .filter(
            F.col("upcoming_30_day_expenses").isNull()
            |
            F.col("upcoming_payment_count").isNull()
            |
            (
                F.col("upcoming_30_day_expenses")
                != F.coalesce(
                    F.col("calculated_expenses"),
                    F.lit(0)
                )
            )
            |
            (
                F.col("upcoming_payment_count")
                != F.coalesce(
                    F.col("calculated_count"),
                    F.lit(0)
                )
            )
        )

        .count()
    )

    record_result(
        "Gold",
        GOLD_TABLES["summary"],
        "upcoming_expense_reconciliation",
        "Financial Accuracy",
        failed
    )


# ==================================================
# 16. AI Financial Context Validation
# ==================================================

def validate_ai_context(dataframe):

    if dataframe is None:
        return

    table_name = GOLD_TABLES["ai_context"]

    required = [
        "customer_id",
        "financial_context_json",
        "data_classification",
        "_source_batch_id"
    ]

    if not check_required_columns(
        dataframe,
        "AI",
        table_name,
        required
    ):
        return

    check_not_empty(
        dataframe,
        "AI",
        table_name
    )

    check_null_values(
        dataframe,
        "AI",
        table_name,
        required
    )

    check_duplicates(
        dataframe,
        "AI",
        table_name,
        ["customer_id"]
    )

    records = dataframe.select(
        *required
    ).limit(2).collect()

    record_result(
        "AI",
        table_name,
        "single_demo_customer",
        "Validity",
        0 if len(records) == 1 else 1
    )

    if len(records) != 1:
        return

    invalid = 0

    for row in records:

        try:

            context = json.loads(
                row["financial_context_json"]
            )

            metadata = context["metadata"]

            summary = context["financial_summary"]

            upcoming = context["upcoming_expenses"]

            if (
                row["data_classification"]
                != "SYNTHETIC"
            ):
                raise ValueError(
                    "Invalid data classification"
                )

            if (
                metadata["data_classification"]
                != "SYNTHETIC"
            ):
                raise ValueError(
                    "Invalid context classification"
                )

            if (
                metadata["customer_id"]
                != row["customer_id"]
            ):
                raise ValueError(
                    "Customer identifier mismatch"
                )

            if (
                str(metadata["source_batch_id"])
                != str(row["_source_batch_id"])
            ):
                raise ValueError(
                    "Source batch mismatch"
                )

            calculated_total = sum(
                (
                    Decimal(
                        str(
                            item[
                                "estimated_payment_amount"
                            ]
                        )
                    )
                    for item in upcoming
                ),
                Decimal("0.00")
            )

            expected_total = Decimal(
                str(
                    summary[
                        "upcoming_30_day_expenses"
                    ]
                )
            )

            if calculated_total != expected_total:

                raise ValueError(
                    "AI expense reconciliation failed"
                )

            if (
                len(upcoming)
                != summary["upcoming_payment_count"]
            ):

                raise ValueError(
                    "AI payment count mismatch"
                )

        except Exception as error:

            invalid += 1

            logger.warning(
                "AI context validation failed: %s",
                type(error).__name__
            )

    record_result(
        "AI",
        table_name,
        "valid_financial_context",
        "Accuracy and Traceability",
        invalid
    )


# ==================================================
# 17. Persist Data Quality Audit Results
# ==================================================

def write_audit_results():

    schema = """
        run_id STRING,
        validation_timestamp TIMESTAMP,
        layer STRING,
        table_name STRING,
        check_name STRING,
        quality_dimension STRING,
        failed_records LONG,
        status STRING,
        severity STRING,
        details STRING
    """

    audit_df = spark.createDataFrame(
        DQ_RESULTS,
        schema=schema
    )

    (
        audit_df.write

        .format("delta")

        .mode("append")

        .saveAsTable(AUDIT_TABLE)
    )

    logger.info(
        "Data quality results persisted"
    )

    return audit_df


# ==================================================
# 18. Data Quality Summary
# ==================================================

def display_quality_summary(audit_df):

    summary = (
        audit_df

        .groupBy(
            "layer",
            "status",
            "severity"
        )

        .agg(
            F.count("*")
            .alias("total_checks"),

            F.sum("failed_records")
            .alias("total_violations")
        )

        .orderBy(
            "layer",
            "status"
        )
    )

    summary.show(
        truncate=False
    )

    total_checks = audit_df.count()

    passed_checks = (
        audit_df
        .filter(F.col("status") == "PASS")
        .count()
    )

    pass_rate = (
        round(
            passed_checks / total_checks * 100,
            2
        )
        if total_checks
        else 0
    )

    logger.info(
        "Total checks: %s",
        total_checks
    )

    logger.info(
        "Passed checks: %s",
        passed_checks
    )

    logger.info(
        "Validation check pass rate: %s%%",
        pass_rate
    )

    return pass_rate


# ==================================================
# 19. Execute Validation Pipeline
# ==================================================

def run_data_quality_pipeline():

    DQ_RESULTS.clear()

    logger.info(
        "Starting Steerplan data quality validation"
    )

    try:

        bronze = validate_relational_layer(
            "Bronze",
            BRONZE_TABLES
        )

        silver = validate_relational_layer(
            "Silver",
            SILVER_TABLES
        )

        reconcile_transactions(
            bronze["transactions"],
            silver["transactions"]
        )

        gold = {
            name: read_table("Gold", table_name)

            for name, table_name
            in GOLD_TABLES.items()
        }

        for name, dataframe in gold.items():

            if dataframe is None:
                continue

            check_currency(
                dataframe,
                "Gold",
                GOLD_TABLES[name]
            )

            if name not in [
                "recurring",
                "upcoming"
            ]:

                check_not_empty(
                    dataframe,
                    "Gold",
                    GOLD_TABLES[name]
                )

        check_batch_consistency(
            {
                GOLD_TABLES[name]: dataframe

                for name, dataframe
                in gold.items()
            },
            "Gold",
            "_source_batch_id"
        )

        reconcile_gold_spending(
            gold["summary"],
            gold["spending"]
        )

        reconcile_upcoming_expenses(
            gold["summary"],
            gold["upcoming"]
        )

        validate_ai_context(
            gold["ai_context"]
        )

    except Exception as error:

        record_result(
            "Pipeline",
            "data_quality",
            "validation_execution",
            "Availability",
            1,
            details=type(error).__name__
        )

        write_audit_results()

        logger.exception(
            "Validation execution failed"
        )

        raise

    audit_df = write_audit_results()

    display_quality_summary(audit_df)

    critical_failures = (
        audit_df

        .filter(
            (F.col("status") == "FAIL")
            &
            (F.col("severity") == "ERROR")
        )

        .count()
    )

    if critical_failures > 0:

        raise RuntimeError(
            f"{critical_failures} critical "
            "data quality checks failed. "
            "Review dq_validation_results."
        )

    logger.info(
        "No critical data quality failures detected"
    )

    return audit_df


# ==================================================
# 20. Pipeline Entry Point
# ==================================================

if __name__ == "__main__":

    run_data_quality_pipeline()
