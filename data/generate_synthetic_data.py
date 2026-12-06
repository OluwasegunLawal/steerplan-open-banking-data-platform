"""
Steerplan - Synthetic Financial Data Generator

Generates fictional banking transactions for demonstrating
financial analytics and data engineering workflows.

No real customer data is used.
"""

import csv
import random
import calendar

from datetime import date
from pathlib import Path
from decimal import Decimal

random.seed(42)

OUTPUT_PATH = Path(__file__).parent / "synthetic_transactions.csv"

transactions = []


def add_transaction(account_id, transaction_date,
                    description, amount):

    transactions.append({
        "transaction_id": f"DEMO{len(transactions) + 1:06d}",
        "account_id": account_id,
        "transaction_date": transaction_date.isoformat(),
        "description": description,
        "amount": Decimal(str(amount)).quantize(Decimal("0.01")),
        "currency": "GBP"
    })


# Generate six months of financial activity
for month in range(6, 12):

    year = 2026
    days = calendar.monthrange(year, month)[1]

    # Monthly income
    add_transaction(
        "ACC001", date(year, month, 1),
        "Monthly Salary", 3200
    )

    # Recurring financial commitments
    recurring_payments = [
        (2, "Monthly Rent", -950),
        (5, "Netflix Subscription", -12.99),
        (8, "Mobile Phone Bill", -35),
        (10, "Electricity Bill", -85),
        (12, "Internet Subscription", -30),
        (15, "Gym Membership", -29.99),
        (20, "Water Bill", -25),
        (25, "Council Tax", -145)
    ]

    for day, description, amount in recurring_payments:
        add_transaction(
            "ACC001",
            date(year, month, day),
            description,
            amount
        )

    # Variable daily expenditure
    merchants = [
        ("Tesco", 10, 90),
        ("Sainsburys", 10, 80),
        ("Transport for London", 3, 15),
        ("Amazon", 10, 120),
        ("Restaurant", 15, 65),
        ("Coffee Shop", 3, 12),
        ("Uber", 8, 40),
        ("Boots", 5, 35)
    ]

    for _ in range(40):

        merchant, minimum, maximum = random.choice(merchants)

        amount = Decimal(
            random.randint(minimum * 100, maximum * 100)
        ) / 100

        add_transaction(
            "ACC001",
            date(year, month, random.randint(1, days)),
            merchant,
            -amount
        )

    # Internal savings transfer
    add_transaction(
        "ACC001", date(year, month, 27),
        "Transfer to Savings", -300
    )

    add_transaction(
        "ACC002", date(year, month, 27),
        "Transfer from Current Account", 300
    )


# Sort transactions chronologically
transactions.sort(
    key=lambda row: row["transaction_date"]
)


# Export synthetic data
with OUTPUT_PATH.open(
    "w", newline="", encoding="utf-8"
) as file:

    writer = csv.DictWriter(
        file,
        fieldnames=[
            "transaction_id",
            "account_id",
            "transaction_date",
            "description",
            "amount",
            "currency"
        ]
    )

    writer.writeheader()
    writer.writerows(transactions)


print(f"Generated {len(transactions)} synthetic transactions.")
print(f"Dataset saved to: {OUTPUT_PATH}")
