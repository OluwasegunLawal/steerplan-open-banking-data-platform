"""
Steerplan - Open Banking Data Ingestion Pipeline

Maintainer: Oluwasegun Lawal

Purpose:
Demonstrate the extraction, transformation, validation
and loading of Open Banking financial data into PostgreSQL.

Architecture:
    Yapily-style API Responses
        -> Python Data Ingestion
        -> PostgreSQL Relational Tables
        -> Microsoft Fabric Lakehouse
        -> Bronze, Silver and Gold Layers
        -> Financial Analytics and AI Financial Intelligence

Data Privacy:
This is a non-production technical demonstration of
the data engineering workflow used at Steerplan.

All financial records are synthetic. No real customer
information, production credentials, bearer tokens or
proprietary production source code are included.

The simulated API responses use simplified demonstration
schemas and do not make live requests to Yapily.
"""

import os
import csv
import logging
import psycopg2

from pathlib import Path
from datetime import date, datetime, timezone, time
from decimal import Decimal
from collections import defaultdict
from psycopg2.extras import execute_values


# ==================================================
# 1. Logging Configuration
# ==================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


# ==================================================
# 2. Project Configuration
# ==================================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_PATH = (
    PROJECT_ROOT
    / "data"
    / "synthetic_transactions.csv"
)

BATCH_SIZE = 1000

CURRENCY = "GBP"

# Fictional opening balances at the beginning
# of the synthetic transaction history.

OPENING_BALANCES = {
    "ACC001": Decimal("2500.00"),
    "ACC002": Decimal("1500.00")
}


# ==================================================
# 3. PostgreSQL Database Connection
# ==================================================

def get_db_connection():
    """
    Establish a PostgreSQL connection using
    environment variables.

    Credentials must never be committed to GitHub.
    """

    password = os.getenv("DB_PASSWORD")

    if not password:
        raise EnvironmentError(
            "DB_PASSWORD environment variable is required."
        )

    return psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        database=os.getenv("DB_NAME", "steerplan_demo"),
        user=os.getenv("DB_USER", "postgres"),
        password=password,
        connect_timeout=10,
        application_name="steerplan_demo_ingestion"
    )


# ==================================================
# 4. Simulated Yapily Accounts Endpoint
# ==================================================

def fetch_accounts():
    """
    Simulate the extraction of connected bank accounts
    from an Open Banking API.
    """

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


# ==================================================
# 5. Read and Validate Synthetic Transaction Data
# ==================================================

def read_synthetic_transactions(valid_account_ids):
    """
    Read the generated synthetic transaction dataset.

    Validate required columns, account references,
    transaction identifiers, dates and monetary values.
    """

    if not DATA_PATH.exists():

        raise FileNotFoundError(
            f"Synthetic dataset not found: {DATA_PATH}. "
            "Run data/generate_synthetic_data.py first."
        )

    required_columns = {
        "transaction_id",
        "account_id",
        "transaction_date",
        "description",
        "amount",
        "currency"
    }

    transactions_by_account = defaultdict(list)

    seen_transactions = set()

    with DATA_PATH.open(
        "r",
        encoding="utf-8",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        if not required_columns.issubset(
            set(reader.fieldnames or [])
        ):

            raise ValueError(
                "Synthetic dataset is missing required columns."
            )

        for line_number, row in enumerate(reader, start=2):

            account_id = row["account_id"].strip()
            transaction_id = row["transaction_id"].strip()
            currency = row["currency"].strip().upper()

            # Validate account reference
            if account_id not in valid_account_ids:

                raise ValueError(
                    f"Invalid account reference at row "
                    f"{line_number}: {account_id}"
                )

            # Validate transaction identifier
            if not transaction_id:

                raise ValueError(
                    f"Missing transaction ID at row "
                    f"{line_number}"
                )

            # Validate transaction uniqueness
            transaction_key = (
                account_id,
                transaction_id
            )

            if transaction_key in seen_transactions:

                raise ValueError(
                    f"Duplicate transaction detected at "
                    f"row {line_number}: {transaction_key}"
                )

            seen_transactions.add(transaction_key)

            # Validate transaction date
            transaction_date = date.fromisoformat(
                row["transaction_date"].strip()
            )

            # Preserve financial precision
            amount = Decimal(row["amount"].strip())

            if not amount.is_finite():

                raise ValueError(
                    f"Invalid monetary amount at row "
                    f"{line_number}"
                )

            if amount != amount.quantize(Decimal("0.01")):

                raise ValueError(
                    f"Invalid monetary precision at row "
                    f"{line_number}"
                )

            # This demonstration supports GBP only
            if currency != CURRENCY:

                raise ValueError(
                    f"Unsupported currency at row "
                    f"{line_number}: {currency}"
                )

            # Construct a simplified API-style record
            transactions_by_account[account_id].append({
                "id": transaction_id,
                "date": transaction_date.isoformat(),
                "description": row["description"].strip(),
                "amount": str(amount),
                "currency": currency
            })

    if not seen_transactions:

        raise ValueError(
            "The synthetic transaction dataset is empty."
        )

    logger.info(
        "Validated %s synthetic transactions",
        len(seen_transactions)
    )

    return transactions_by_account


# ==================================================
# 6. Simulated Yapily Transactions Endpoint
# ==================================================

def fetch_transactions(
    account_id,
    transactions_by_account
):
    """
    Simulate account-level financial transaction
    extraction from the Yapily transactions endpoint.

    The public demonstration reads synthetic records
    instead of accessing live banking services.
    """

    transactions = transactions_by_account.get(
        account_id,
        []
    )

    return {
        "data": transactions
    }


# ==================================================
# 7. Simulated Yapily Balances Endpoint
# ==================================================

def fetch_balances(
    account_id,
    transactions_response,
    snapshot_date
):
    """
    Generate a synthetic account balance using the
    opening balance and cumulative transaction amounts.

    In production, balances are retrieved from the
    Open Banking balances endpoint.

    This calculation is used only to keep the
    demonstration dataset internally consistent.
    """

    opening_balance = OPENING_BALANCES[account_id]

    net_transactions = sum(
        (
            Decimal(str(transaction["amount"]))
            for transaction
            in transactions_response["data"]
        ),
        Decimal("0.00")
    )

    closing_balance = (
        opening_balance + net_transactions
    ).quantize(Decimal("0.01"))

    balance_timestamp = datetime.combine(
        snapshot_date,
        time(23, 59, 59),
        tzinfo=timezone.utc
    )

    return {
        "data": [
            {
                "type": "AVAILABLE",
                "amount": str(closing_balance),
                "currency": CURRENCY,
                "dateTime": balance_timestamp.isoformat()
            }
        ]
    }


# ==================================================
# 8. Transform Accounts into Relational Records
# ==================================================

def transform_accounts(response):
    """
    Flatten account API responses into structured
    PostgreSQL records.
    """

    return [
        (
            account["id"],
            account["institutionId"],
            account["type"],
            account["currency"]
        )
        for account in response["data"]
    ]


# ==================================================
# 9. Transform Transactions into Relational Records
# ==================================================

def transform_transactions(account_id, response):
    """
    Convert financial transaction responses into
    structured relational records.

    Monetary values use Decimal to preserve precision.
    """

    return [
        (
            transaction["id"],
            account_id,
            date.fromisoformat(transaction["date"]),
            transaction["description"],
            Decimal(str(transaction["amount"])),
            transaction["currency"]
        )
        for transaction in response["data"]
    ]


# ==================================================
# 10. Transform Balances into Relational Records
# ==================================================

def transform_balances(account_id, response):
    """
    Convert balance responses into structured
    account balance snapshot records.
    """

    return [
        (
            account_id,
            balance["type"],
            Decimal(str(balance["amount"])),
            balance["currency"],
            datetime.fromisoformat(
                balance["dateTime"].replace(
                    "Z",
                    "+00:00"
                )
            )
        )
        for balance in response["data"]
    ]


# ==================================================
# 11. Load Accounts into PostgreSQL
# ==================================================

def load_accounts(cursor, records):
    """
    Insert or update connected bank accounts.

    Upserts allow the same ingestion process to be
    executed repeatedly without creating duplicate
    account records.
    """

    if not records:
        return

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

    execute_values(
        cursor,
        query,
        records,
        page_size=BATCH_SIZE
    )

    logger.info(
        "Processed %s account records",
        len(records)
    )


# ==================================================
# 12. Load Transactions into PostgreSQL
# ==================================================

def load_transactions(cursor, records):
    """
    Batch load financial transactions into PostgreSQL.

    The composite key prevents duplicate transactions
    for the same account during repeated ingestion.
    """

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

        ON CONFLICT (
            account_id,
            transaction_id
        )
        DO UPDATE SET
            transaction_date = EXCLUDED.transaction_date,
            description = EXCLUDED.description,
            amount = EXCLUDED.amount,
            currency = EXCLUDED.currency;
    """

    execute_values(
        cursor,
        query,
        records,
        page_size=BATCH_SIZE
    )

    logger.info(
        "Processed %s transaction records",
        len(records)
    )


# ==================================================
# 13. Load Account Balances into PostgreSQL
# ==================================================

def load_balances(cursor, records):
    """
    Store account balance snapshots.

    The composite key preserves balance history while
    preventing duplicate snapshots for the same
    account, balance type and timestamp.
    """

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

    execute_values(
        cursor,
        query,
        records,
        page_size=BATCH_SIZE
    )

    logger.info(
        "Processed %s balance records",
        len(records)
    )


# ==================================================
# 14. End-to-End Open Banking Ingestion Pipeline
# ==================================================

def run_ingestion():
    """
    Execute the complete synthetic Open Banking
    ingestion workflow.

    PostgreSQL serves as the relational source system
    for downstream Microsoft Fabric processing.
    """

    logger.info(
        "Starting Steerplan Open Banking demo ingestion"
    )

    connection = None

    try:

        # ------------------------------------------
        # Extract connected bank accounts
        # ------------------------------------------

        accounts_response = fetch_accounts()

        accounts = transform_accounts(
            accounts_response
        )

        valid_account_ids = {
            account["id"]
            for account in accounts_response["data"]
        }

        # ------------------------------------------
        # Read and validate synthetic transactions
        # ------------------------------------------

        transactions_by_account = (
            read_synthetic_transactions(
                valid_account_ids
            )
        )

        # Use a consistent snapshot date across
        # all accounts in the demonstration.

        snapshot_date = max(
            date.fromisoformat(transaction["date"])
            for transactions
            in transactions_by_account.values()
            for transaction in transactions
        )

        # ------------------------------------------
        # Establish PostgreSQL connection
        # ------------------------------------------

        connection = get_db_connection()

        logger.info(
            "PostgreSQL connection established"
        )

        total_transactions = 0
        total_balances = 0

        with connection.cursor() as cursor:

            # Load parent account records first
            load_accounts(cursor, accounts)

            # --------------------------------------
            # Process account-level financial data
            # --------------------------------------

            for account in accounts_response["data"]:

                account_id = account["id"]

                logger.info(
                    "Processing synthetic account %s",
                    account_id
                )

                # Extract transaction data
                transactions_response = fetch_transactions(
                    account_id,
                    transactions_by_account
                )

                # Transform transaction data
                transactions = transform_transactions(
                    account_id,
                    transactions_response
                )

                # Load transaction data
                load_transactions(
                    cursor,
                    transactions
                )

                total_transactions += len(transactions)

                # Extract simulated account balances
                balances_response = fetch_balances(
                    account_id,
                    transactions_response,
                    snapshot_date
                )

                # Transform balance data
                balances = transform_balances(
                    account_id,
                    balances_response
                )

                # Load balance data
                load_balances(
                    cursor,
                    balances
                )

                total_balances += len(balances)

        # Commit only after all records are processed
        connection.commit()

        logger.info(
            "Ingestion completed successfully"
        )

        logger.info(
            "Ingestion summary | Accounts: %s | "
            "Transactions: %s | Balances: %s",
            len(accounts),
            total_transactions,
            total_balances
        )

        logger.info(
            "Financial data is available in PostgreSQL "
            "for downstream Microsoft Fabric ingestion"
        )

    except Exception:

        if connection is not None:

            connection.rollback()

            logger.warning(
                "Database transaction rolled back"
            )

        logger.exception(
            "Open Banking ingestion pipeline failed"
        )

        raise

    finally:

        if connection is not None:

            connection.close()

            logger.info(
                "PostgreSQL connection closed"
            )


# ==================================================
# 15. Pipeline Entry Point
# ==================================================

if __name__ == "__main__":
    run_ingestion()
