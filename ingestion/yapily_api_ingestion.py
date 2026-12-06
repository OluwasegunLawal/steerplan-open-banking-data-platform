"""
Steerplan - Open Banking Data Ingestion

Author: Oluwasegun Lawal

Purpose:
Demonstrate the extraction, transformation and loading
of Open Banking data into PostgreSQL.

This is a non-production implementation using synthetic
Yapily-style API responses. No real customer information
or production credentials are used.
"""

import os
import logging
import psycopg2

from decimal import Decimal
from psycopg2.extras import execute_values


# --------------------------------------------------
# 1. Logging configuration
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# 2. PostgreSQL connection
# --------------------------------------------------

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        database=os.getenv("DB_NAME", "steerplan_demo"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.environ["DB_PASSWORD"]
    )


# --------------------------------------------------
# 3. Synthetic Open Banking API responses
# --------------------------------------------------

def fetch_accounts():
    """Simulate the Yapily accounts endpoint."""

    return {
        "data": [
            {
                "id": "ACC001",
                "currency": "GBP",
                "type": "CURRENT",
                "institutionId": "DEMO_BANK_001"
            },
            {
                "id": "ACC002",
                "currency": "GBP",
                "type": "SAVINGS",
                "institutionId": "DEMO_BANK_001"
            }
        ]
    }


def fetch_transactions(account_id):
    """Simulate account-level transaction extraction."""

    transactions = {
        "ACC001": [
            {
                "id": "TXN001",
                "date": "2026-11-01",
                "description": "Monthly Salary",
                "amount": 3200.00,
                "currency": "GBP"
            },
            {
                "id": "TXN002",
                "date": "2026-11-02",
                "description": "Monthly Rent",
                "amount": -950.00,
                "currency": "GBP"
            },
            {
                "id": "TXN003",
                "date": "2026-11-03",
                "description": "Supermarket",
                "amount": -85.50,
                "currency": "GBP"
            },
            {
                "id": "TXN004",
                "date": "2026-11-05",
                "description": "Netflix Subscription",
                "amount": -12.99,
                "currency": "GBP"
            },
            {
                "id": "TXN005",
                "date": "2026-11-07",
                "description": "Transport",
                "amount": -45.00,
                "currency": "GBP"
            }
        ],
        "ACC002": [
            {
                "id": "TXN006",
                "date": "2026-11-05",
                "description": "Savings Deposit",
                "amount": 500.00,
                "currency": "GBP"
            }
        ]
    }

    return {"data": transactions.get(account_id, [])}


def fetch_balances(account_id):
    """Simulate the Yapily balances endpoint."""

    balances = {
        "ACC001": 2106.51,
        "ACC002": 4500.00
    }

    return {
        "data": [
            {
                "type": "AVAILABLE",
                "amount": balances[account_id],
                "currency": "GBP",
                "dateTime": "2026-11-30T12:00:00Z"
            }
        ]
    }


# --------------------------------------------------
# 4. Flatten JSON into relational records
# --------------------------------------------------

def transform_accounts(response):

    return [
        (
            account["id"],
            account["institutionId"],
            account["type"],
            account["currency"]
        )
        for account in response["data"]
    ]


def transform_transactions(account_id, response):

    return [
        (
            transaction["id"],
            account_id,
            transaction["date"],
            transaction["description"],
            Decimal(str(transaction["amount"])),
            transaction["currency"]
        )
        for transaction in response["data"]
    ]


def transform_balances(account_id, response):

    return [
        (
            account_id,
            balance["type"],
            Decimal(str(balance["amount"])),
            balance["currency"],
            balance["dateTime"]
        )
        for balance in response["data"]
    ]


# --------------------------------------------------
# 5. Load accounts into PostgreSQL
# --------------------------------------------------

def load_accounts(cursor, records):

    query = """
        INSERT INTO accounts (
            account_id,
            institution_id,
            account_type,
            currency
        )
        VALUES %s
        ON CONFLICT (account_id)
        DO UPDATE SET
            institution_id = EXCLUDED.institution_id,
            account_type = EXCLUDED.account_type,
            currency = EXCLUDED.currency;
    """

    execute_values(cursor, query, records)

    logger.info("Processed %s accounts", len(records))


# --------------------------------------------------
# 6. Load transactions into PostgreSQL
# --------------------------------------------------

def load_transactions(cursor, records):

    if not records:
        return

    query = """
        INSERT INTO transactions (
            transaction_id,
            account_id,
            transaction_date,
            description,
            amount,
            currency
        )
        VALUES %s
        ON CONFLICT (account_id, transaction_id)
        DO UPDATE SET
            transaction_date = EXCLUDED.transaction_date,
            description = EXCLUDED.description,
            amount = EXCLUDED.amount,
            currency = EXCLUDED.currency;
    """

    execute_values(cursor, query, records)

    logger.info(
        "Processed %s transactions", len(records)
    )


# --------------------------------------------------
# 7. Load account balances into PostgreSQL
# --------------------------------------------------

def load_balances(cursor, records):

    if not records:
        return

    query = """
        INSERT INTO balances (
            account_id,
            balance_type,
            balance_amount,
            currency,
            balance_timestamp
        )
        VALUES %s
        ON CONFLICT (
            account_id,
            balance_type,
            balance_timestamp
        )
        DO UPDATE SET
            balance_amount = EXCLUDED.balance_amount,
            currency = EXCLUDED.currency;
    """

    execute_values(cursor, query, records)

    logger.info("Processed %s balances", len(records))


# --------------------------------------------------
# 8. End-to-end ingestion pipeline
# --------------------------------------------------

def run_ingestion():

    logger.info("Starting Open Banking demo ingestion")

    connection = None

    try:
        connection = get_db_connection()

        with connection.cursor() as cursor:

            accounts_response = fetch_accounts()
            accounts = transform_accounts(accounts_response)

            load_accounts(cursor, accounts)

            for account in accounts_response["data"]:

                account_id = account["id"]

                logger.info(
                    "Processing account %s", account_id
                )

                # Extract and load transactions
                transactions_response = fetch_transactions(
                    account_id
                )

                transactions = transform_transactions(
                    account_id,
                    transactions_response
                )

                load_transactions(cursor, transactions)

                # Extract and load account balances
                balances_response = fetch_balances(
                    account_id
                )

                balances = transform_balances(
                    account_id,
                    balances_response
                )

                load_balances(cursor, balances)

        connection.commit()

        logger.info("Ingestion completed successfully")

    except Exception:

        if connection is not None:
            connection.rollback()

        logger.exception("Ingestion pipeline failed")
        raise

    finally:

        if connection is not None:
            connection.close()


if __name__ == "__main__":
    run_ingestion()

