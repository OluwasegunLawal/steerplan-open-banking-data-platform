-- ==================================================
-- Steerplan Open Banking Data Platform
-- PostgreSQL Relational Database Schema
-- Author: Oluwasegun Lawal
--
-- Non-production demonstration using synthetic data.
-- ==================================================


-- 1. Accounts table

CREATE TABLE IF NOT EXISTS accounts (
    account_id VARCHAR(100) PRIMARY KEY,
    institution_id VARCHAR(100) NOT NULL,
    account_type VARCHAR(50) NOT NULL,
    currency CHAR(3) NOT NULL
);


-- 2. Transactions table

CREATE TABLE IF NOT EXISTS transactions (
    transaction_id VARCHAR(100) NOT NULL,
    account_id VARCHAR(100) NOT NULL,
    transaction_date DATE NOT NULL,
    description TEXT,
    amount NUMERIC(18, 2) NOT NULL,
    currency CHAR(3) NOT NULL,

    PRIMARY KEY (account_id, transaction_id),

    FOREIGN KEY (account_id)
        REFERENCES accounts(account_id)
);


-- 3. Account balances table

CREATE TABLE IF NOT EXISTS balances (
    account_id VARCHAR(100) NOT NULL,
    balance_type VARCHAR(50) NOT NULL,
    balance_amount NUMERIC(18, 2) NOT NULL,
    currency CHAR(3) NOT NULL,
    balance_timestamp TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (
        account_id,
        balance_type,
        balance_timestamp
    ),

    FOREIGN KEY (account_id)
        REFERENCES accounts(account_id)
);


-- 4. Performance optimisation indexes

CREATE INDEX IF NOT EXISTS idx_transactions_date
ON transactions(transaction_date);

CREATE INDEX IF NOT EXISTS idx_transactions_account_date
ON transactions(account_id, transaction_date);

CREATE INDEX IF NOT EXISTS idx_balances_timestamp
ON balances(balance_timestamp);
