# -----------------------------------------------------------------------------
# 1. Spark session and source dataset loading
# -----------------------------------------------------------------------------

import os

import sys

os.environ['PYSPARK_PYTHON'] = sys.executable

os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("AML_Project") \
    .master("local[*]") \
    .config("spark.eventLog.enabled", "false") \
    .getOrCreate()

sc = spark.sparkContext

base_path = "file:///home/talentum/Lab_practice/AML-Detection-Project/dataset/original"

transaction_DF = (
    spark.read.option("header", "true")
    .option("inferSchema", "false")
    .option("sep", ",")
    .csv(f"{base_path}/financial_transactions.txt")

)

merchant_DF = (
    spark.read.option("header", "true")
    .option("inferSchema", "false")
    .option("sep", ",")
    .csv(f"{base_path}/merchant.csv")

)

persons_DF = (
    spark.read.option("header", "true")
    .option("inferSchema", "false")
    .option("sep", ",")
    .csv(f"{base_path}/person.csv")

)

# -----------------------------------------------------------------------------
# 2. NULL and blank value checks

from pyspark.sql.functions import col, trim, when, sum

def check_missing_values(df):
    expressions = []
    for column_name in df.columns:
        expressions.append(
            sum(
                when(col(column_name).isNull(), 1)
                .otherwise(0)
            ).alias(column_name + "_null")
        )
        expressions.append(
            sum(
                when(
                    trim(col(column_name)) == "",
                    1
                ).otherwise(0)
            ).alias(column_name + "_blank")
        )
    return df.agg(*expressions)

transaction_missing = check_missing_values(transaction_DF)

persons_missing = check_missing_values(persons_DF)

merchant_missing = check_missing_values(merchant_DF)

transaction_missing.show(truncate=False)

persons_missing.show(truncate=False)

merchant_missing.show(truncate=False)

# -----------------------------------------------------------------------------
# 3. Data type inspection

# Transaction dataset

print("Transaction Data Types:")

print(transaction_DF.dtypes)

# Persons dataset

print("\nPersons Data Types:")

print(persons_DF.dtypes)

# Merchant dataset

print("\nMerchant Data Types:")

print(merchant_DF.dtypes)

# -----------------------------------------------------------------------------
# 4. Full-row duplicate checks

# Transaction duplicates

print(
    "Transaction Duplicates:",
    transaction_DF.count() - transaction_DF.dropDuplicates().count()

)

# Person duplicates

print(
    "Person Duplicates:",
    persons_DF.count() - persons_DF.dropDuplicates().count()

)

# Merchant duplicates

print(
    "Merchant Duplicates:",
    merchant_DF.count() - merchant_DF.dropDuplicates().count()

)

# -----------------------------------------------------------------------------
# 5. Duplicate identifier and account checks

# Duplicate person IDs

persons_DF.groupBy("person_id") \
    .count() \
    .filter(col("count") > 1) \
    .show()

# Duplicate merchant IDs

merchant_DF.groupBy("merchant_id") \
    .count() \
    .filter(col("count") > 1) \
    .show()

merchant_DF.filter(
    col("merchant_id") == "c000060"

).show(truncate=False)

persons_DF.groupBy(
    "bank", "bank_account_number"

).count().filter(
    col("count") > 1

).show(truncate=False)

merchant_DF.groupBy(
    "bank", "bank_account_number"

).count().filter(
    col("count") > 1

).show(truncate=False)

person_accounts = persons_DF.select(
    "bank",
    "bank_account_number"

)

merchant_accounts = merchant_DF.select(
    "bank",
    "bank_account_number"

)

common_accounts = person_accounts.join(
    merchant_accounts,
    on=["bank", "bank_account_number"],
    how="inner"

)

print("Common Person-Merchant Accounts:", common_accounts.count())

common_accounts.show(truncate=False)

# -----------------------------------------------------------------------------
# 6. Repeated transaction attribute combination check

transaction_DF.groupBy(
    "Timestamp",
    "From Bank",
    "From Account",
    "To Bank",
    "To Account",
    "Amount Paid",
    "Payment Currency",
    "Payment Format"

).count().filter(
    col("count") > 1

).show(20, truncate=False)

# -----------------------------------------------------------------------------
# 7. Transaction categorical value profiling

categorical_columns = [
    "Receiving Currency",
    "Payment Currency",
    "Payment Format",
    "Is Laundering"

]

for column_name in categorical_columns:
    print(f"\nDistinct values in {column_name}:")
    transaction_DF.select(
        column_name
    ).distinct().show(100, truncate=False)

# Frequency distribution and percentage for transaction categories

from pyspark.sql.functions import col, count, round

for column_name in categorical_columns:
    print(f"\nFrequency Distribution: {column_name}")
    frequency_DF = transaction_DF.groupBy(
        column_name
    ).agg(
        count("*").alias("total_records")
    ).withColumn(
        "percentage",
        round(
            col("total_records") * 100 / transaction_DF.count(),
            2
        )
    ).orderBy(
        col("total_records").desc()
    )
    frequency_DF.show(100, truncate=False)

# -----------------------------------------------------------------------------
# 8. Transaction amount profiling

from pyspark.sql.functions import min, max, avg

transaction_DF.select(
    min("Amount Received").alias("min_received"),
    max("Amount Received").alias("max_received"),
    avg("Amount Received").alias("avg_received"),
    min("Amount Paid").alias("min_paid"),
    max("Amount Paid").alias("max_paid"),
    avg("Amount Paid").alias("avg_paid")

).show(truncate=False)

from pyspark.sql.functions import col

transaction_DF.filter(
    col("Amount Received").cast("double").isNull()

).count()

transaction_DF.filter(
    col("Amount Paid").cast("double").isNull()

).count()

# -----------------------------------------------------------------------------
# 8. Transaction amount profiling

from pyspark.sql.functions import min, max, avg

transaction_DF.select(
    min(col("Amount Received").cast("double")).alias("min_received"),
    max(col("Amount Received").cast("double")).alias("max_received"),
    avg(col("Amount Received").cast("double")).alias("avg_received"),
    min(col("Amount Paid").cast("double")).alias("min_paid"),
    max(col("Amount Paid").cast("double")).alias("max_paid"),
    avg(col("Amount Paid").cast("double")).alias("avg_paid")

).show(truncate=False)

transaction_DF.select(
    sum(
        when(col("Amount Received").cast("double") == 0, 1).otherwise(0)
    ).alias("zero_received"),
    sum(
        when(col("Amount Received").cast("double") < 0, 1).otherwise(0)
    ).alias("negative_received"),
    sum(
        when(col("Amount Paid").cast("double") == 0, 1).otherwise(0)
    ).alias("zero_paid"),
    sum(
        when(col("Amount Paid").cast("double") < 0, 1).otherwise(0)
    ).alias("negative_paid")

).show()

transaction_DF.select(
    "Timestamp",
    "From Bank",
    "From Account",
    "To Bank",
    "To Account",
    "Amount Received",
    "Receiving Currency",
    "Amount Paid",
    "Payment Currency"

).orderBy(
    col("Amount Paid").cast("double").desc()

).show(20, truncate=False)

# -----------------------------------------------------------------------------
# 9. Transaction timestamp validation

from pyspark.sql.functions import to_timestamp

transaction_DF.filter(
    to_timestamp(
        col("Timestamp"),
        "yyyy-MM-dd HH:mm:ss"
    ).isNull()

).count()

from pyspark.sql.functions import min, max

transaction_DF.select(
    min(
        to_timestamp(col("Timestamp"), "yyyy-MM-dd HH:mm:ss")
    ).alias("earliest_transaction"),
    max(
        to_timestamp(col("Timestamp"), "yyyy-MM-dd HH:mm:ss")
    ).alias("latest_transaction")

).show(truncate=False)

# -----------------------------------------------------------------------------
# 10. Person categorical value profiling

person_categorical_columns = [
    "person_education",
    "person_gender",
    "person_marital_status",
    "person_occupation"

]

for column_name in person_categorical_columns:
    print(f"\nDistinct values in {column_name}:")
    persons_DF.select(
        column_name
    ).distinct().show(100, truncate=False)

# Check the counts of undocumented categorical codes

#This will tell us how many person records contain 2, 8 and 9.

from pyspark.sql.functions import count

for column_name in person_categorical_columns:
    print(f"\nFrequency Distribution: {column_name}")
    persons_DF.groupBy(
        column_name
    ).agg(
        count("*").alias("total_records")
    ).orderBy(
        col("total_records").desc()
    ).show(100, truncate=False)

persons_DF.filter(
    (col("person_marital_status") == "2") &
    (col("person_occupation").isin("8", "9"))

).select(
    "person_id",
    "bank_account_number",
    "person_age",
    "person_education",
    "person_gender",
    "person_marital_status",
    "person_occupation"

).show(30, truncate=False)

from pyspark.sql.functions import sum, when

persons_DF.select(
    sum(
        when(col("person_marital_status") == "2", 1).otherwise(0)
    ).alias("marital_status_2"),
    sum(
        when(col("person_occupation") == "8", 1).otherwise(0)
    ).alias("occupation_8"),
    sum(
        when(col("person_occupation") == "9", 1).otherwise(0)
    ).alias("occupation_9"),
    sum(
        when(
            (col("person_marital_status") == "2") &
            (col("person_occupation").isin("8", "9")),
            1
        ).otherwise(0)
    ).alias("both_conditions")

).show()

# -----------------------------------------------------------------------------
# 11. Merchant categorical value profiling

merchant_categorical_columns = [
    "description",
    "type",
    "industry",
    "operating_status"

]

for column_name in merchant_categorical_columns:
    print(f"\nDistinct values in {column_name}:")
    merchant_DF.select(
        column_name
    ).distinct().show(100, truncate=False)

# Frequency distribution for merchant categories

from pyspark.sql.functions import count, col

for column_name in [
    "type",
    "industry",
    "operating_status"

]:
    print(f"\nFrequency Distribution: {column_name}")
    merchant_DF.groupBy(
        column_name
    ).agg(
        count("*").alias("total_records")
    ).orderBy(
        col("total_records").desc()
    ).show(100, truncate=False)

from pyspark.sql.functions import col

# -----------------------------------------------------------------------------
# 12. Merchant registered capital validation

invalid_capital = merchant_DF.filter(
    col("registered_capital").cast("double").isNull()

)

print("Invalid registered capital values:", invalid_capital.count())

invalid_capital.select(
    "merchant_id",
    "registered_capital"

).show(20, truncate=False)

from pyspark.sql.functions import min, max, avg, sum, when

merchant_DF.select(
    min(col("registered_capital").cast("double")).alias("min_capital"),
    max(col("registered_capital").cast("double")).alias("max_capital"),
    avg(col("registered_capital").cast("double")).alias("avg_capital"),
    sum(
        when(col("registered_capital").cast("double") == 0, 1)
        .otherwise(0)
    ).alias("zero_capital"),
    sum(
        when(col("registered_capital").cast("double") < 0, 1)
        .otherwise(0)
    ).alias("negative_capital")

).show(truncate=False)

# -----------------------------------------------------------------------------
# 13. Merchant establishment date validation

from pyspark.sql.functions import to_date

invalid_establishment_dates = merchant_DF.filter(
    to_date(
        col("establishment_date"),
        "yyyy/M/d"
    ).isNull()

)

print(
    "Invalid establishment dates:",
    invalid_establishment_dates.count()

)

invalid_establishment_dates.select(
    "merchant_id",
    "establishment_date"

).show(20, truncate=False)

from pyspark.sql.functions import min, max

merchant_DF.select(
    min(
        to_date(col("establishment_date"), "yyyy/M/d")
    ).alias("oldest_establishment_date"),
    max(
        to_date(col("establishment_date"), "yyyy/M/d")
    ).alias("newest_establishment_date")

).show(truncate=False)

# -----------------------------------------------------------------------------
# 14. Merchant legal representative reference validation

invalid_representatives = merchant_DF.join(
    persons_DF,
    merchant_DF["legal_representative_id"] == persons_DF["person_id"],
    "left_anti"

)

print(
    "Invalid legal representative references:",
    invalid_representatives.count()

)

invalid_representatives.select(
    "merchant_id",
    "legal_representative_id"

).show(20, truncate=False)

# Recheck duplicate merchant identifiers and inspect the result

duplicate_merchant_ids = merchant_DF.groupBy(
    "merchant_id"

).count().filter(
    col("count") > 1

)

print(
    "Total duplicate merchant IDs:",
    duplicate_merchant_ids.count()

)

duplicate_merchant_ids.show(100, truncate=False)

from pyspark.sql.functions import col

# -----------------------------------------------------------------------------
# 15. Transaction sender and receiver account reference validation

sender_accounts = transaction_DF.select(
    col("From Bank").alias("bank"),
    col("From Account").alias("bank_account_number")

).distinct()

known_accounts = (
    persons_DF.select("bank", "bank_account_number")
    .union(
        merchant_DF.select("bank", "bank_account_number")
    )
    .distinct()

)

invalid_sender_accounts = sender_accounts.join(
    known_accounts,
    ["bank", "bank_account_number"],
    "left_anti"

)

print(
    "Unknown sender account combinations:",
    invalid_sender_accounts.count()

)

invalid_sender_accounts.show(20, truncate=False)

receiver_accounts = transaction_DF.select(
    col("To Bank").alias("bank"),
    col("To Account").alias("bank_account_number")

).distinct()

invalid_receiver_accounts = receiver_accounts.join(
    known_accounts,
    ["bank", "bank_account_number"],
    "left_anti"

)

print(
    "Unknown receiver account combinations:",
    invalid_receiver_accounts.count()

)

invalid_receiver_accounts.show(20, truncate=False)

# -----------------------------------------------------------------------------
# 16. Account number consistency across banks

all_accounts = (
    persons_DF.select("bank", "bank_account_number")
    .union(
        merchant_DF.select("bank", "bank_account_number")
    )
    .distinct()

)

duplicate_account_numbers = all_accounts.groupBy(
    "bank_account_number"

).count().filter(
    col("count") > 1

)

print(
    "Account numbers associated with multiple banks:",
    duplicate_account_numbers.count()

)

duplicate_account_numbers.show(20, truncate=False)

# -----------------------------------------------------------------------------
# 17. Compare received and paid transaction amounts

amount_comparison = transaction_DF.filter(
    col("Amount Received").cast("double") !=
    col("Amount Paid").cast("double")

)

print(
    "Transactions with different received and paid amounts:",
    amount_comparison.count()

)

amount_comparison.select(
    "Amount Received",
    "Receiving Currency",
    "Amount Paid",
    "Payment Currency"

).show(20, truncate=False)

# -----------------------------------------------------------------------------
# 18. Identify self-transfer transactions

self_transfers = transaction_DF.filter(
    (col("From Bank") == col("To Bank")) &
    (col("From Account") == col("To Account"))

)

print(
    "Total self-transfer transactions:",
    self_transfers.count()

)

self_transfers.select(
    "Timestamp",
    "From Bank",
    "From Account",
    "To Bank",
    "To Account",
    "Amount Paid",
    "Payment Currency"

).show(20, truncate=False)

from pyspark.sql.functions import to_timestamp, col

# -----------------------------------------------------------------------------
# 19. Check transactions outside the 2025 date range

invalid_year_transactions = transaction_DF.filter(
    (to_timestamp(col("Timestamp"), "yyyy-MM-dd HH:mm:ss") < "2025-01-01") |
    (to_timestamp(col("Timestamp"), "yyyy-MM-dd HH:mm:ss") >= "2026-01-01")

)

print(
    "Transactions outside 2025:",
    invalid_year_transactions.count()

)

from pyspark.sql.functions import count

# -----------------------------------------------------------------------------
# 6. Repeated transaction attribute combination check

transaction_DF.groupBy(
    "Payment Format",
    "Is Laundering"

).agg(
    count("*").alias("total_transactions")

).orderBy(
    "Payment Format",
    "Is Laundering"

).show(truncate=False)

# -----------------------------------------------------------------------------
# 21. Person age validation

invalid_age = persons_DF.filter(
    col("person_age").cast("int").isNull()

)

print("Invalid age values:", invalid_age.count())

invalid_age.select(
    "person_id",
    "person_age"

).show(20, truncate=False)

from pyspark.sql.functions import min, max, avg, sum, when

persons_DF.select(
    min(col("person_age").cast("int")).alias("min_age"),
    max(col("person_age").cast("int")).alias("max_age"),
    avg(col("person_age").cast("int")).alias("avg_age"),
    sum(
        when(col("person_age").cast("int") == 0, 1)
        .otherwise(0)
    ).alias("zero_age"),
    sum(
        when(col("person_age").cast("int") < 0, 1)
        .otherwise(0)
    ).alias("negative_age")

).show(truncate=False)

print("Unexpected marital status records:")

persons_DF.filter(
    col("person_marital_status") == "2"

).groupBy(
    "person_marital_status"

).count().show()

print("Unexpected occupation records:")

persons_DF.filter(
    col("person_occupation").isin("8", "9")

).groupBy(
    "person_occupation"

).count().show()
