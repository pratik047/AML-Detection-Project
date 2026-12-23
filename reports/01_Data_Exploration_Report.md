# 01 – Data Exploration Report

## 1. Project Overview

**Project Name:** AML – Anti-Money Laundering & Suspicious Money Flow Detection

**Objective:** To analyze financial transactions and identify suspicious money flows using Big Data technologies.

## 2. Data Source

The project uses the TransXion dataset, stored in an AWS S3 bucket.

- **Storage:** Amazon S3
- **Bucket:** `aml-detection-project`
- **Data Layer:** Bronze
- **Processing Platform:** Databricks
- **Processing Engine:** Apache Spark (PySpark)

## 3. Datasets Overview

Three datasets were loaded from the Bronze layer.

| Dataset | Records | Columns |
|---|---:|---:|
| Financial Transactions | 3,029,170 | 11 |
| Persons | 46,400 | 8 |
| Merchants | 1,330 | 10 |
| **Total** | **3,076,900** | **29** |

## 4. Dataset Description

### 4.1 Financial Transactions

Contains financial transaction details.

Important columns:
- Timestamp
- From Bank
- From Account
- To Bank
- To Account
- Amount Received
- Receiving Currency
- Amount Paid
- Payment Currency
- Payment Format
- Is Laundering

### 4.2 Persons

Contains information about individuals associated with bank accounts.

Important columns:
- person_id
- bank_account_number
- bank
- person_age
- person_education
- person_gender
- person_marital_status
- person_occupation

### 4.3 Merchants

Contains information about merchants and their business accounts.

Important columns:
- merchant_id
- bank_account_number
- bank
- description
- type
- registered_capital
- industry
- operating_status
- establishment_date
- legal_representative_id

## 5. Data Loading Configuration

The datasets were loaded using the PySpark DataFrame API.

- Header: Enabled
- Schema inference: Disabled
- CSV separator: Comma
- Initial data types: String

All three datasets were successfully read from the AWS S3 Bronze layer in Databricks.

## 6. Initial Observations

1. The financial transactions dataset contains more than 3 million records.
2. The transactions dataset contains sender and receiver account information.
3. The persons dataset contains individual and bank account details.
4. The merchants dataset contains business and bank account details.
5. The `Is Laundering` column represents the target label for identifying laundering transactions.
6. All columns were initially loaded as StringType because schema inference was disabled.
7. The three datasets were successfully loaded and their record counts were verified.

## 7. Conclusion

The initial data exploration confirmed that all three datasets were successfully loaded from AWS S3 into Databricks using PySpark.

The datasets contain financial transaction, person, and merchant information required for further analysis.

The next stage is to perform data quality checks to identify missing values, duplicates, invalid records, and other data inconsistencies.