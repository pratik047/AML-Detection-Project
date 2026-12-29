# 02 – Data Quality Assessment Report

## 1. Introduction

Data quality assessment is an important step in the Anti-Money Laundering (AML) Detection project. Before performing data preprocessing, transformation, and suspicious transaction analysis, the raw datasets must be checked for missing values, duplicates, invalid records, and inconsistencies.

This report documents the data quality checks performed on the three datasets stored in the AWS S3 Bronze layer.

## 2. Dataset Information

| Dataset | Records | Columns |
|---|---:|---:|
| Financial Transactions | 3,029,170 | 11 |
| Persons | 46,400 | 8 |
| Merchants | 1,330 | 10 |
| **Total** | **3,076,900** | **29** |

**Data Source:** AWS S3 – Bronze Layer

## 3. Data Quality Checks Performed

The following checks were performed using PySpark DataFrame API.

| No. | Data Quality Check | Result |
|---:|---|---|
| 1 | NULL value validation | No NULL values found |
| 2 | Blank value validation | No blank values found |
| 3 | Full-row duplicate validation | No full-row duplicates found |
| 4 | Duplicate Person ID validation | No duplicate Person IDs found |
| 5 | Duplicate Merchant ID validation | 1 duplicate Merchant ID found |
| 6 | Duplicate bank and account combinations | No duplicates found |
| 7 | Person–Merchant account overlap | No overlapping accounts found |
| 8 | Invalid transaction amount validation | No invalid numeric values found |
| 9 | Zero or negative transaction amounts | No zero or negative amounts found |
| 10 | Invalid transaction timestamp validation | No invalid timestamps found |
| 11 | Transactions outside 2025 | No records found |
| 12 | Invalid merchant capital validation | No invalid numeric values found |
| 13 | Zero or negative merchant capital | No zero or negative values found |
| 14 | Invalid merchant establishment dates | No invalid dates found |
| 15 | Invalid legal representative references | No invalid references found |
| 16 | Unknown sender account validation | No unknown sender accounts found |
| 17 | Unknown receiver account validation | No unknown receiver accounts found |
| 18 | Self-transfer transaction validation | 39 records found |
| 19 | Invalid person age validation | No invalid numeric values found |
| 20 | Unexpected marital status codes | Code `2` found in 7,199 records |
| 21 | Unexpected occupation codes | Codes `8` and `9` found in 7,382 records combined |

## 4. Important Findings

### 4.1 Duplicate Merchant ID

One duplicate Merchant ID was identified:

- Merchant ID: `c000060`
- The identifier appears in two records.
- The records require further inspection to determine whether they represent conflicting merchant information.

**Recommendation:** Investigate both records before deciding whether to retain, merge, or remove one of them.

### 4.2 Self-Transfer Transactions

A total of **39 self-transfer transactions** were identified.

These are transactions where the sender and receiver account are the same.

**Recommendation:** Retain these records for investigation because they may be relevant to suspicious transaction analysis.

### 4.3 Unexpected Categorical Values

The following unexpected categorical codes were identified:

| Column | Unexpected Code | Record Count |
|---|---:|---:|
| Marital Status | 2 | 7,199 |
| Occupation | 8 | 3,696 |
| Occupation | 9 | 3,686 |
| **Total unexpected occupation records** | | **7,382** |

**Recommendation:** Investigate the dataset's code definitions before replacing or modifying these values. Do not assume that unexpected codes are invalid without confirming the source-data documentation.

## 5. Numeric and Date Profiling

### 5.1 Transaction Amounts

| Metric | Amount Received | Amount Paid |
|---|---:|---:|
| Minimum | 0.02 | Not recorded here |
| Maximum | 99,991.49 | 99,996.73 |
| Average | 1,577.6748 | 1,581.5089 |

No invalid numeric casts or zero/negative transaction amounts were identified.

### 5.2 Transaction Timestamp

| Metric | Result |
|---|---|
| Earliest transaction | 2025-01-01 00:00:29 |
| Latest transaction | 2025-12-31 22:59:18 |
| Invalid timestamps | 0 |
| Transactions outside 2025 | 0 |

### 5.3 Merchant Capital

| Metric | Result |
|---|---:|
| Minimum capital | 1,128,336.44 |
| Maximum capital | 185,000,000 |
| Average capital | Approximately 22,578,898.13 |
| Zero or negative capital | 0 |

### 5.4 Person Age

| Metric | Result |
|---|---:|
| Minimum age | 18 |
| Maximum age | 78 |
| Average age | Approximately 41.94 |
| Invalid numeric ages | 0 |

## 6. Additional Transaction Analysis

The following additional profiling results were observed:

| Metric | Record Count |
|---|---:|
| Transactions with different received and paid amounts | 2,770,484 |
| Transactions with equal received and paid amounts | 258,686 |
| Self-transfer transactions | 39 |
| Laundering transactions (`Is Laundering = 1`) | 4,641 |
| Non-laundering transactions (`Is Laundering = 0`) | 3,024,529 |

The difference between received and paid amounts should not automatically be considered a data-quality error. It may reflect currency conversion, fees, or other transaction characteristics and requires business-level investigation.

## 7. Data Quality Assessment Summary

The validation identified the following areas requiring attention:

1. One duplicate Merchant ID (`c000060`).
2. Thirty-nine self-transfer transactions.
3. Unexpected marital status code `2` in 7,199 records.
4. Unexpected occupation codes `8` and `9` in 7,382 records combined.

Other major checks, including NULL values, blank values, full-row duplicates, invalid numeric values, invalid dates, and unknown account references, did not identify issues in the reported results.

## 8. Conclusion

The data quality assessment was performed on 3,076,900 records across the Financial Transactions, Persons, and Merchants datasets using PySpark.

The datasets showed good overall structural and numeric quality based on the checks performed. However, a duplicate Merchant ID, self-transfer transactions, and unexpected categorical codes require further investigation.

The identified records should not be removed blindly because some may contain useful information for Anti-Money Laundering analysis.

The validated datasets can proceed to the next stage after the identified issues are reviewed and appropriate preprocessing decisions are documented.

---

**Project:** Anti-Money Laundering (AML) – Suspicious Money Flow Detection  
**Technology:** PySpark, Databricks, AWS S3  
**Storage Layer:** Bronze  
**Report:** 02 – Data Quality Assessment