"""
Steerplan - Microsoft Fabric Gold Financial Analytics

Maintainer: Oluwasegun Lawal

Purpose:
Transform validated Silver financial datasets into
business-ready financial intelligence supporting
spending analysis, recurring payment detection,
upcoming expense estimates and AI financial context.

Architecture:
    Silver Delta Tables
        -> PySpark Financial Aggregations
        -> Recurring Payment Detection
        -> Upcoming Expense Estimation
        -> Gold Delta Tables

This is an AI-assisted, non-production technical
demonstration using synthetic financial data.

The analytical rules are illustrative and do not
represent confidential production source code.

The two synthetic accounts belong to one fictional
customer. All monetary values are denominated in GBP.
"""

import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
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

spark.conf.set("spark.sql.session.timeZone", "UTC")

MONEY_TYPE = DecimalType(18, 2)

MIN_RECURRING_MONTHS = 3


# ==================================================
# 2. Read Silver Financial Datasets
# ==================================================

def read_silver_tables():

    accounts = spark.table("silver_accounts")
    transactions = spark.table("silver_transactions")
    balances = spark.table("silver_balances")

    return accounts, transactions, balances


# ==================================================
# 3. Validate Silver Batch Consistency
# ==================================================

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
                "Expected one Silver batch per table"
            )

        batch_id = batches[0]["_batch_id"]

        if batch_id is None:
            raise ValueError("Missing Silver batch ID")

        batch_ids.add(batch_id)

    if len(batch_ids) != 1:
        raise ValueError(
            "Silver tables contain inconsistent batches"
        )

    return next(iter(batch_ids))


# ==================================================
# 4. Monthly Spending by Category
# ==================================================

def calculate_monthly_spending(transactions):

    return (
        transactions

        .filter(
            F.col("transaction_type") == "EXPENSE"
        )

        .groupBy(
            "month_start",
            "currency",
            "spending_category"
        )

        .agg(
            F.sum("expense_amount")
            .cast(MONEY_TYPE)
            .alias("total_spending"),

            F.count("*")
            .alias("transaction_count"),

            F.avg("expense_amount")
            .cast(MONEY_TYPE)
            .alias("average_transaction_amount")
        )
    )


# ==================================================
# 5. Monthly Income Versus Expenditure
# ==================================================

def calculate_income_vs_expenditure(transactions):

    monthly_finances = (
        transactions

        .groupBy(
            "month_start",
            "currency"
        )

        .agg(
            F.sum("income_amount")
            .cast(MONEY_TYPE)
            .alias("total_income"),

            F.sum("expense_amount")
            .cast(MONEY_TYPE)
            .alias("total_expenditure"),

            F.sum("other_credit_amount")
            .cast(MONEY_TYPE)
            .alias("total_other_credits"),

            F.sum("amount")
            .cast(MONEY_TYPE)
            .alias("net_account_movement"),

            F.count("*")
            .alias("transaction_count")
        )

        .withColumn(
            "net_income_after_expenses",

            (
                F.col("total_income")
                - F.col("total_expenditure")
            ).cast(MONEY_TYPE)
        )

        .withColumn(
            "net_external_cash_flow",

            (
                F.col("total_income")
                + F.col("total_other_credits")
                - F.col("total_expenditure")
            ).cast(MONEY_TYPE)
        )

        .withColumn(
            "income_retention_rate",

            F.when(
                F.col("total_income") > 0,

                F.round(
                    (
                        F.col("net_income_after_expenses")
                        / F.col("total_income")
                    ) * 100,
                    2
                )
            )
        )
    )

    return monthly_finances


# ==================================================
# 6. Detect Recurring Financial Commitments
# ==================================================

def detect_recurring_payments(transactions):
    """
    Identify candidate monthly recurring payments.

    Demonstration rules:
    - At least three consecutive months.
    - Exactly one matching payment per observed month.
    - Latest payment occurred in the latest data month.
    - Payment dates remain within a seven-day range.
    - Payment amounts vary by no more than 20%.

    These are heuristic rules, not guaranteed
    predictions of future financial commitments.
    """

    expenses = (
        transactions

        .filter(
            F.col("transaction_type") == "EXPENSE"
        )

        .withColumn(
            "merchant_key",
            F.lower(F.trim(F.col("description")))
        )

        .withColumn(
            "payment_day",
            F.dayofmonth("transaction_date")
        )
    )

    latest_month = (
        transactions
        .agg(F.max("month_start").alias("latest_month"))
        .first()["latest_month"]
    )

    recurring = (
        expenses

        .groupBy(
            "account_id",
            "merchant_key",
            "currency",
            "spending_category"
        )

        .agg(
            F.count("*")
            .alias("payment_count"),

            F.countDistinct("month_start")
            .alias("months_observed"),

            F.min("month_start")
            .alias("first_payment_month"),

            F.max("month_start")
            .alias("last_payment_month"),

            F.max("transaction_date")
            .alias("last_payment_date"),

            F.avg("expense_amount")
            .cast(MONEY_TYPE)
            .alias("estimated_payment_amount"),

            F.min("expense_amount")
            .alias("minimum_payment_amount"),

            F.max("expense_amount")
            .alias("maximum_payment_amount"),

            F.min("payment_day")
            .alias("earliest_payment_day"),

            F.max("payment_day")
            .alias("latest_payment_day"),

            F.round(F.avg("payment_day"))
            .cast("int")
            .alias("expected_payment_day")
        )

        .withColumn(
            "month_span",

            (
                F.months_between(
                    "last_payment_month",
                    "first_payment_month"
                ).cast("int") + 1
            )
        )

        .withColumn(
            "payment_amount_variation",

            F.when(
                F.col("estimated_payment_amount") > 0,

                (
                    F.col("maximum_payment_amount")
                    - F.col("minimum_payment_amount")
                ) / F.col("estimated_payment_amount")
            )
        )

        .filter(
            (
                F.col("months_observed")
                >= MIN_RECURRING_MONTHS
            )

            & (
                F.col("payment_count")
                == F.col("months_observed")
            )

            & (
                F.col("month_span")
                == F.col("months_observed")
            )

            & (
                F.col("last_payment_month")
                == F.lit(latest_month)
            )

            & (
                F.col("latest_payment_day")
                - F.col("earliest_payment_day")
                <= 7
            )

            & (
                F.col("payment_amount_variation")
                <= 0.20
            )
        )

        .withColumn(
            "payment_frequency",
            F.lit("MONTHLY")
        )

        .withColumn(
            "detection_method",
            F.lit("RULE_BASED")
        )
    )

    return recurring


# ==================================================
# 7. Estimate Upcoming Financial Expenses
# ==================================================

def forecast_upcoming_expenses(
    recurring_payments,
    as_of_date
):
    """
    Estimate the next monthly payment date.

    Forecasts use the latest synthetic transaction
    date as the analytical reference date.
    """

    forecasts = (
        recurring_payments

        .withColumn(
            "next_payment_month",

            F.add_months(
                F.col("last_payment_month"),
                1
            )
        )

        .withColumn(
            "forecast_payment_day",

            F.least(
                F.col("expected_payment_day"),

                F.dayofmonth(
                    F.last_day("next_payment_month")
                )
            )
        )

        .withColumn(
            "expected_payment_date",

            F.expr(
                "date_add(next_payment_month, "
                "forecast_payment_day - 1)"
            )
        )

        .withColumn(
            "forecast_as_of_date",
            F.lit(as_of_date).cast("date")
        )

        .withColumn(
            "days_until_payment",

            F.datediff(
                "expected_payment_date",
                "forecast_as_of_date"
            )
        )

        .filter(
            F.col("days_until_payment") > 0
        )

        .withColumn(
            "forecast_status",
            F.lit("ESTIMATED")
        )

        .select(
            "account_id",
            "merchant_key",
            "spending_category",
            "currency",
            "estimated_payment_amount",
            "expected_payment_date",
            "forecast_as_of_date",
            "days_until_payment",
            "forecast_status"
        )
    )

    return forecasts


# ==================================================
# 8. Calculate Latest Account Balances
# ==================================================

def calculate_latest_balances(balances):

    balance_window = (
        Window

        .partitionBy(
            "account_id",
            "balance_type"
        )

        .orderBy(
            F.col("balance_timestamp").desc()
        )
    )

    latest_balances = (
        balances

        .filter(
            F.col("balance_type") == "AVAILABLE"
        )

        .withColumn(
            "row_number",
            F.row_number().over(balance_window)
        )

        .filter(F.col("row_number") == 1)

        .drop("row_number")
    )

    return latest_balances


# ==================================================
# 9. Generate Consolidated Financial Summary
# ==================================================

def generate_financial_summary(
    accounts,
    transactions,
    balances,
    monthly_finances,
    upcoming_expenses,
    as_of_date
):

    account_summary = (
        accounts

        .groupBy("currency")

        .agg(
            F.countDistinct("account_id")
            .alias("connected_accounts")
        )
    )

    latest_balances = calculate_latest_balances(
        balances
    )

    balance_summary = (
        latest_balances

        .groupBy("currency")

        .agg(
            F.sum("balance_amount")
            .cast(MONEY_TYPE)
            .alias("total_available_balance"),

            F.countDistinct("account_id")
            .alias("accounts_with_balances")
        )
    )

    latest_month = (
        monthly_finances

        .agg(
            F.max("month_start")
            .alias("latest_month")
        )

        .first()["latest_month"]
    )

    latest_month_summary = (
        monthly_finances

        .filter(
            F.col("month_start") == F.lit(latest_month)
        )

        .select(
            "currency",
            "month_start",
            "total_income",
            "total_expenditure",
            "total_other_credits",
            "net_income_after_expenses",
            "net_external_cash_flow",
            "income_retention_rate"
        )
    )

    upcoming_summary = (
        upcoming_expenses

        .filter(
            F.col("days_until_payment") <= 30
        )

        .groupBy("currency")

        .agg(
            F.sum("estimated_payment_amount")
            .cast(MONEY_TYPE)
            .alias("upcoming_30_day_expenses"),

            F.count("*")
            .alias("upcoming_payment_count")
        )
    )

    transaction_summary = (
        transactions

        .groupBy("currency")

        .agg(
            F.count("*")
            .alias("total_transactions"),

            F.min("transaction_date")
            .alias("history_start_date"),

            F.max("transaction_date")
            .alias("history_end_date")
        )
    )

    summary = (
        account_summary

        .join(
            balance_summary,
            on="currency",
            how="left"
        )

        .join(
            latest_month_summary,
            on="currency",
            how="left"
        )

        .join(
            upcoming_summary,
            on="currency",
            how="left"
        )

        .join(
            transaction_summary,
            on="currency",
            how="left"
        )

        .fillna({
            "upcoming_30_day_expenses": 0,
            "upcoming_payment_count": 0
        })

        .withColumn(
            "upcoming_30_day_expenses",
            F.col("upcoming_30_day_expenses")
            .cast(MONEY_TYPE)
        )

        .withColumn(
            "balance_coverage_complete",

            F.coalesce(
                F.col("connected_accounts")
                == F.col("accounts_with_balances"),
                F.lit(False)
            )
        )

        .withColumn(
            "estimated_balance_after_upcoming_expenses",

            F.when(
                F.col("balance_coverage_complete"),

                (
                    F.col("total_available_balance")
                    - F.col("upcoming_30_day_expenses")
                ).cast(MONEY_TYPE)
            )
        )

        .withColumn(
            "summary_as_of_date",
            F.lit(as_of_date).cast("date")
        )

        .withColumn(
            "data_classification",
            F.lit("SYNTHETIC")
        )
    )

    return summary


# ==================================================
# 10. Validate Gold Financial Aggregations
# ==================================================

def validate_financial_aggregations(
    transactions,
    monthly_spending,
    monthly_finances
):

    source_expenses = (
        transactions

        .agg(
            F.sum("expense_amount")
            .alias("total")
        )

        .first()["total"]
    )

    gold_spending = (
        monthly_spending

        .agg(
            F.sum("total_spending")
            .alias("total")
        )

        .first()["total"]
    )

    gold_expenditure = (
        monthly_finances

        .agg(
            F.sum("total_expenditure")
            .alias("total")
        )

        .first()["total"]
    )

    if not (
        source_expenses
        == gold_spending
        == gold_expenditure
    ):
        raise ValueError(
            "Financial expenditure reconciliation failed"
        )

    source_income = (
        transactions

        .agg(
            F.sum("income_amount")
            .alias("total")
        )

        .first()["total"]
    )

    gold_income = (
        monthly_finances

        .agg(
            F.sum("total_income")
            .alias("total")
        )

        .first()["total"]
    )

    if source_income != gold_income:

        raise ValueError(
            "Financial income reconciliation failed"
        )

    logger.info(
        "Financial aggregation reconciliation passed"
    )


# ==================================================
# 11. Write Gold Delta Tables
# ==================================================

def write_gold_table(
    dataframe,
    table_name,
    batch_id,
    allow_empty=False
):

    gold_dataframe = (
        dataframe

        .withColumn(
            "_source_batch_id",
            F.lit(batch_id)
        )

        .withColumn(
            "_gold_processed_timestamp",
            F.current_timestamp()
        )
    )

    source_count = gold_dataframe.count()

    if source_count == 0 and not allow_empty:

        raise ValueError(
            f"{table_name}: empty dataset"
        )

    (
        gold_dataframe.write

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
        "Written %s | Records: %s",
        table_name,
        target_count
    )

    return target_count


# ==================================================
# 12. Execute Gold Analytics Pipeline
# ==================================================

def run_gold_analytics():

    logger.info(
        "Starting Steerplan Gold financial analytics"
    )

    try:

        accounts, transactions, balances = (
            read_silver_tables()
        )

        batch_id = validate_batch_consistency(
            accounts,
            transactions,
            balances
        )

        as_of_date = (
            transactions

            .agg(
                F.max("transaction_date")
                .alias("as_of_date")
            )

            .first()["as_of_date"]
        )

        if as_of_date is None:

            raise ValueError(
                "No financial transaction history found"
            )

        monthly_spending = (
            calculate_monthly_spending(
                transactions
            )
        )

        monthly_finances = (
            calculate_income_vs_expenditure(
                transactions
            )
        )

        recurring_payments = (
            detect_recurring_payments(
                transactions
            )
        )

        upcoming_expenses = (
            forecast_upcoming_expenses(
                recurring_payments,
                as_of_date
            )
        )

        financial_summary = (
            generate_financial_summary(
                accounts,
                transactions,
                balances,
                monthly_finances,
                upcoming_expenses,
                as_of_date
            )
        )

        validate_financial_aggregations(
            transactions,
            monthly_spending,
            monthly_finances
        )

        gold_tables = {
            "gold_monthly_spending":
                (monthly_spending, False),

            "gold_income_vs_expenditure":
                (monthly_finances, False),

            "gold_recurring_payments":
                (recurring_payments, True),

            "gold_upcoming_expenses":
                (upcoming_expenses, True),

            "gold_financial_summary":
                (financial_summary, False)
        }

        results = {}

        for table_name, config in gold_tables.items():

            dataframe, allow_empty = config

            results[table_name] = write_gold_table(
                dataframe,
                table_name,
                batch_id,
                allow_empty
            )

        logger.info(
            "Gold financial analytics completed"
        )

        for table_name, count in results.items():

            logger.info(
                "%s | Records: %s",
                table_name,
                count
            )

        return results

    except Exception:

        logger.exception(
            "Gold financial analytics pipeline failed"
        )

        raise


# ==================================================
# 13. Pipeline Entry Point
# ==================================================

if __name__ == "__main__":

    results = run_gold_analytics()

    spark.table(
        "gold_income_vs_expenditure"
    ).orderBy(
        "month_start"
    ).show(truncate=False)

    spark.table(
        "gold_upcoming_expenses"
    ).orderBy(
        "expected_payment_date"
    ).show(truncate=False)

    spark.table(
        "gold_financial_summary"
    ).show(truncate=False)
