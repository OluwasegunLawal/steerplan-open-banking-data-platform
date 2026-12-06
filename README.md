# Steerplan – Open Banking Data Engineering & AI-Powered Financial Intelligence

**Published Technical Article:** [Behind Steerplan: Engineering Smarter Personal Finance with Open Banking and AI](https://steerplan.ai/blog/behind-steerplan-the-data-engineering-under-a-personal-finance-app)

*Author: Oluwasegun Lawal | Published: 8 November 2026*

## Project Overview

Steerplan is a digital financial technology platform designed to help users understand their financial activities, monitor spending and make informed financial decisions through Open Banking and AI-powered financial intelligence.

This repository provides a technical demonstration of the data engineering processes and architectural approaches I contribute to at Steerplan.

## My Technical Contribution

As a Data Engineer at Steerplan, my contributions include:

- Integrating Open Banking financial data through Yapily APIs.
- Developing data ingestion and transformation processes.
- Structuring financial transaction data using PostgreSQL.
- Leveraging Microsoft Fabric, Python and PySpark for data processing and analytics.
- Developing financial datasets to support spending analysis and upcoming expense insights.
- Preparing structured financial context to support AI-powered financial assistance.
- Implementing data validation and quality checks.

## Technology Stack

| Technology | Purpose |
|---|---|
| Yapily API | Open Banking integration |
| Python | API ingestion and data processing |
| PostgreSQL | Financial data storage |
| Microsoft Fabric | Data engineering and analytics |
| PySpark | Data cleansing and transformation |
| SQL | Financial data modelling and aggregation |
| AI / LLM | Context-aware financial intelligence |

## System Architecture

The data engineering workflow integrates Open Banking APIs with PostgreSQL and Microsoft Fabric to transform financial transactions into actionable financial intelligence.

```mermaid
flowchart TD
    A[UK Banking Institutions] --> B[Yapily Open Banking API]
    B --> C[Python API Ingestion]
    C --> D[(PostgreSQL Database)]
    D --> E[Microsoft Fabric]
    E --> F[PySpark and SQL Transformations]
    F --> G[Financial Intelligence Layer]
    G --> H[Steerplan User Dashboard]
    G --> I[AI Financial Assistant]
```

The public demonstration uses synthetic financial data to illustrate the production workflow without exposing confidential information or customer records.


## End-to-End Data Engineering Workflow

The demonstration will cover the following stages:

1. Open Banking data extraction.
2. Financial transaction ingestion.
3. Raw data storage.
4. Data cleansing and standardisation.
5. Transaction categorisation and transformation.
6. Financial data modelling and aggregation.
7. Spending analytics and upcoming expense insights.
8. Structured financial context for AI-powered assistance.

## Project Objectives

- Demonstrate the integration of Open Banking and modern data engineering technologies.
- Illustrate how raw financial transactions can be transformed into meaningful financial insights.
- Demonstrate the role of data engineering in supporting AI-powered financial products.
- Document my technical contributions and the engineering principles behind the solution.

## Data Privacy and Security

This repository is a non-production technical demonstration using synthetic financial data and sanitised code to illustrate the engineering processes undertaken at Steerplan.

No real customer information, production credentials, bearer tokens, confidential financial records or proprietary production source code are included.

The demonstration is intended to explain the technical workflow without compromising customer privacy or commercial confidentiality.

## Project Status

Technical demonstration under development.

## Author

**Oluwasegun Lawal**

Data Engineer | Microsoft Fabric | Open Banking | Financial Data Engineering | AI-Powered Analytics

## Product Website

https://steerplan.ai







## Financial Analytics and Visualisation

The following visualisations demonstrate how raw financial transactions can be transformed into actionable financial insights using PySpark and a medallion data architecture.

### Monthly Income vs Expenditure

![Monthly Income vs Expenditure](outputs/monthly_income_vs_expenses.png)

### Spending by Category

![Spending by Category](outputs/spending_by_category.png)

## Reproducible Technical Demonstration

- [Executed Google Colab Notebook](notebooks/Steerplan_Open_Banking_Demonstration.ipynb)
- [Generated Financial Datasets and Outputs](outputs/)
- [Data Quality Validation Results](outputs/data_quality_results.csv)
- [Financial Reconciliation Results](outputs/financial_reconciliation.csv)
- [AI Financial Context](outputs/ai_financial_context.json)

All demonstration outputs use synthetic financial data to protect customer privacy and confidential production information. This AI-assisted demonstration is not the original production implementation.

