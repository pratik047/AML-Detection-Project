# Data Preprocessing Report
## AML – Anti-Money Laundering & Suspicious Money Flow Detection

### 1. Overview

Data preprocessing is an important stage of the AML project. The objective is to clean, standardize, validate, and transform the raw datasets stored in the Bronze Layer before making them available for further analytical processing.

This stage uses **PySpark DataFrame API** in Databricks to process three datasets:

1. Financial Transactions
2. Persons
3. Merchants

After preprocessing, the cleaned datasets are stored in the Silver Layer in Parquet format on Amazon S3.

### 2. Data Sources

The datasets were loaded from the AWS S3 Bronze Layer.

| Dataset | Source File | Initial Records |
|---|---|---:|
| Transactions | financial_transactions.txt | 3,029,170 |
| Persons | person.csv | 46,400 |
| Merchants | merchant.csv | 1,330 |
| **Total** | | **3,076,900** |

**Bronze Layer Location:**

```text
s3://aml-detection-project/bronze/
```

### 3. Preprocessing Operations

The following operations were performed using PySpark.

#### 3.1 Load Bronze Datasets

All three datasets were loaded from Amazon S3 using Spark CSV reader.

The `header=True` option was used to read column names, while `inferSchema=False` initially loaded all columns as strings to allow controlled data type conversion.

#### 3.2 Standardize Column Names

Whitespace was removed from column names to ensure consistency and avoid issues during subsequent transformations.

#### 3.3 Trim Whitespace

Leading and trailing whitespace was removed from string columns across all three datasets using PySpark string functions.

#### 3.4 Investigate Duplicate Merchant IDs

During the Data Quality Check, one duplicate merchant ID, `c000060`, was identified.

The ID appeared in two different records with different merchant details.

Both records were retained because automatically removing one could result in the loss of potentially important merchant information.

#### 3.5 Data Type Conversion

The required columns were converted into appropriate data types.

**Transactions Dataset**

| Column | Data Type |
|---|---|
| Timestamp | Timestamp |
| Amount Received | Double |
| Amount Paid | Double |

Other transaction columns were retained as strings.

**Persons Dataset**

| Column | Data Type |
|---|---|
| person_age | Integer |

Other person attributes were retained as strings.

**Merchants Dataset**

| Column | Data Type |
|---|---|
| registered_capital | Double |
| establishment_date | Date |

Other merchant attributes were retained as strings.

Multiple date formats were handled during establishment date conversion, including `yyyy/M/d`, `yyyy-MM-dd`, and `yyyy/MM/dd`.

### 4. Data Type Conversion Validation

After conversion, validation checks were performed against the original Bronze datasets.

Only non-empty source values that became NULL after conversion were counted as conversion failures.

| Dataset | Column | Conversion Failures |
|---|---|---:|
| Transactions | Timestamp | 0 |
| Transactions | Amount Received | 0 |
| Transactions | Amount Paid | 0 |
| Persons | person_age | 0 |
| Merchants | registered_capital | 0 |
| Merchants | establishment_date | 0 |
| **Total** | | **0** |

**Result:** No data type conversion failures were identified in the validated columns.

### 5. Handling Identified Data Quality Issues

Instead of deleting potentially useful records, additional Boolean flags were introduced to identify records requiring further investigation.

#### 5.1 Self-Transfer Transactions

A self-transfer transaction was identified when both the sender and receiver had the same bank identifier and account number.

A new column, `is_self_transfer`, was added to the Transactions dataset.

| Flag | Records |
|---|---:|
| True | 39 |
| False | 3,029,131 |
| **Total** | **3,029,170** |

The 39 self-transfer transactions were retained for further AML investigation.

#### 5.2 Duplicate Merchant IDs

A new column, `is_duplicate_merchant_id`, was added to the Merchants dataset.

| Flag | Records |
|---|---:|
| True | 2 |
| False | 1,328 |
| **Total** | **1,330** |

Both records associated with merchant ID `c000060` were retained.

**Important:** No records were deleted during this stage to preserve potentially relevant information for subsequent analysis.

### 6. Silver Layer Storage

After preprocessing and validation, the cleaned datasets were stored in Amazon S3 in Parquet format.

**Silver Layer Location:**

```text
s3://aml-detection-project/silver/
```

The output directories are:

```text
silver/
├── transactions/
├── persons/
└── merchants/
```

**Storage Format:** Parquet

**Write Mode:** Overwrite

The overwrite mode replaces previously stored Silver datasets with the newly processed datasets during a full-refresh pipeline execution.

Parquet was selected because it provides:

- Columnar storage.
- Efficient compression.
- Schema preservation.
- Column pruning.
- Predicate pushdown.
- Efficient analytical data access.

### 7. Silver Layer Verification

After writing the datasets, they were read back from their respective S3 locations using Spark Parquet reader.

Record counts were compared with the original Bronze dataset counts.

| Dataset | Bronze Records | Silver Records | Status |
|---|---:|---:|---|
| Transactions | 3,029,170 | 3,029,170 | Verified |
| Persons | 46,400 | 46,400 | Verified |
| Merchants | 1,330 | 1,330 | Verified |
| **Total** | **3,076,900** | **3,076,900** | **Verified** |

All three datasets were successfully stored and read back from the Silver Layer.

No record-count differences were observed.

### 8. Technologies Used

| Technology | Purpose |
|---|---|
| Python | Preprocessing logic |
| PySpark | Distributed data processing and transformation |
| Databricks | Development and execution environment |
| Amazon S3 | Bronze and Silver data storage |
| Parquet | Optimized columnar storage |

### 9. Final Outcome

The Data Preprocessing stage was successfully completed.

The following activities were accomplished:

1. Loaded all three datasets from the Bronze Layer.
2. Standardized column names and trimmed string values.
3. Investigated duplicate merchant IDs without deleting records.
4. Converted required columns into appropriate data types.
5. Validated all six data type conversions.
6. Identified and flagged 39 self-transfer transactions.
7. Identified and flagged two duplicate merchant records.
8. Stored all three cleaned datasets in Parquet format in the Silver Layer.
9. Verified the output datasets by reading them back from Amazon S3 and comparing record counts.

**Final Result:** All 3,076,900 records were successfully processed and verified in the Silver Layer.

### 10. Next Stage

The next stage of the AML project is **Gold Layer – Analytical Queries**.

In this stage, PySpark DataFrame API will be used to perform analytical queries on the cleaned Silver datasets to identify suspicious transaction patterns, unusual money flows, high-risk accounts, merchant activities, and other potential AML indicators.

The analytical outputs will be stored in the Gold Layer and later integrated with the dashboard, Knowledge Graph, and RAG-based investigation assistant.

---

**Project:** AML – Anti-Money Laundering & Suspicious Money Flow Detection  
**Stage:** Data Preprocessing – Bronze to Silver  
**Status:** Completed